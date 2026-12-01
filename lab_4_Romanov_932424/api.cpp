#include <librdkafka/rdkafkacpp.h>
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <cctype>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace std;
using namespace RdKafka;

atomic<unsigned long long> task_counter{0};
mutex states_mutex;
map<string, string> states;
string index_html;

bool send_all(int client, const string& data) {
    size_t sent = 0;
    while (sent < data.size()) {
        ssize_t count = send(client, data.data() + sent, data.size() - sent, 0);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) return false;
        sent += static_cast<size_t>(count);
    }
    return true;
}

int create_server_socket(int port) {
    int server = socket(AF_INET, SOCK_STREAM, 0);
    if (server < 0) return -1;
    int enabled = 1;
    setsockopt(server, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(static_cast<unsigned short>(port));
    if (bind(server, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0 ||
        listen(server, 128) < 0) {
        close(server);
        return -1;
    }
    return server;
}

string kafka_bootstrap() {
    const char* value = getenv("KAFKA_BOOTSTRAP");
    return value ? value : "kafka:9092";
}

bool kafka_available() {
    string error;
    Conf* conf = Conf::create(Conf::CONF_GLOBAL);
    if (conf->set("bootstrap.servers", kafka_bootstrap(), error) !=
        Conf::CONF_OK) {
        delete conf;
        return false;
    }
    unique_ptr<Producer> producer(
        Producer::create(conf, error));
    delete conf;
    if (!producer) return false;

    Metadata* metadata = nullptr;
    ErrorCode result = producer->metadata(
        true, nullptr, &metadata, 3000);
    delete metadata;
    return result == ERR_NO_ERROR;
}

string json_field(const string& json, const string& field) {
    string needle = "\"" + field + "\":\"";
    size_t begin = json.find(needle);
    if (begin == string::npos) return {};
    begin += needle.size();
    size_t end = json.find("\"", begin);
    return end == string::npos ? string{} : json.substr(begin, end - begin);
}

void consume_states() {
    string error;
    Conf* conf = Conf::create(Conf::CONF_GLOBAL);
    conf->set("bootstrap.servers", kafka_bootstrap(), error);
    conf->set("group.id", "cpp-api-state-" + to_string(getpid()), error);
    conf->set("auto.offset.reset", "earliest", error);
    conf->set("enable.auto.commit", "false", error);
    unique_ptr<KafkaConsumer> consumer(
        KafkaConsumer::create(conf, error));
    delete conf;
    if (!consumer || consumer->subscribe({"task_state"}) != ERR_NO_ERROR)
        return;

    while (true) {
        unique_ptr<Message> message(consumer->consume(1000));
        if (!message || message->err() != ERR_NO_ERROR) continue;
        if (!message->key() || !message->payload()) continue;
        string id = *message->key();
        string json(static_cast<const char*>(message->payload()), message->len());
        lock_guard<mutex> lock(states_mutex);
        states[id] = json;
    }
}

bool recv_http_request(int client, string& request) {
    char buffer[4096];
    request.clear();
    while (request.size() < 1024 * 1024) {
        ssize_t count = recv(client, buffer, sizeof(buffer), 0);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) return false;
        request.append(buffer, static_cast<size_t>(count));

        size_t header_end = request.find("\r\n\r\n");
        if (header_end == string::npos) continue;

        size_t content_length = 0;
        size_t pos = request.find("Content-Length:");
        if (pos == string::npos) pos = request.find("content-length:");
        if (pos != string::npos) {
            pos = request.find_first_of("0123456789", pos);
            if (pos != string::npos)
                content_length = stoull(request.substr(pos));
        }
        if (request.size() >= header_end + 4 + content_length)
            return true;
    }
    return false;
}

void send_http(int client, int status, const string& reason,
               const string& content_type, const string& body) {
    string response =
        "HTTP/1.1 " + to_string(status) + " " + reason + "\r\n"
        "Content-Type: " + content_type + "\r\n"
        "Content-Length: " + to_string(body.size()) + "\r\n"
        "Connection: close\r\n\r\n" + body;
    send_all(client, response);
}

string extract_json_text(const string& body) {
    size_t pos = body.find("\"text\"");
    if (pos == string::npos) return {};
    pos = body.find(':', pos);
    if (pos == string::npos) return {};
    pos = body.find('"', pos);
    if (pos == string::npos) return {};
    ++pos;

    string text;
    while (pos < body.size() && body[pos] != '"') {
        if (body[pos] == '\\' && pos + 1 < body.size()) {
            char escaped = body[++pos];
            if (escaped == 'n') text += '\n';
            else if (escaped == 'r') text += '\r';
            else if (escaped == 't') text += '\t';
            else text += escaped;
        } else {
            text += body[pos];
        }
        ++pos;
    }
    return text;
}

void handle_client(int client) {
    string request;
    if (!recv_http_request(client, request)) {
        close(client);
        return;
    }

    size_t header_end = request.find("\r\n\r\n");
    string headers = header_end == string::npos ? request :
                     request.substr(0, header_end);
    size_t line_end = headers.find('\r');
    string request_line = line_end == string::npos ?
                          headers : headers.substr(0, line_end);
    size_t first_space = request_line.find(' ');
    size_t second_space = first_space == string::npos ?
                           string::npos :
                           request_line.find(' ', first_space + 1);
    if (first_space == string::npos || second_space == string::npos) {
        send_http(client, 400, "Bad Request", "application/json",
                  "{\"error\":\"bad request\"}");
        close(client);
        return;
    }

    string method = request_line.substr(0, first_space);
    string path = request_line.substr(
        first_space + 1, second_space - first_space - 1);
    string body = header_end == string::npos ?
                  "" : request.substr(header_end + 4);

    if (method == "GET" && path == "/") {
        send_http(client, 200, "OK", "text/html; charset=utf-8", index_html);
        close(client);
        return;
    }

    if (method == "GET" && path == "/health") {
        if (kafka_available()) {
            send_http(client, 200, "OK", "application/json",
                      "{\"status\":\"ok\"}");
        } else {
            send_http(client, 503, "Service Unavailable", "application/json",
                      "{\"error\":\"Kafka unavailable\"}");
        }
        close(client);
        return;
    }

    string error;
    Conf* conf = Conf::create(Conf::CONF_GLOBAL);
    if (conf->set("bootstrap.servers", kafka_bootstrap(), error) !=
            Conf::CONF_OK ||
        conf->set("acks", "all", error) != Conf::CONF_OK) {
        delete conf;
        send_http(client, 503, "Service Unavailable", "application/json",
                  "{\"error\":\"Kafka unavailable\"}");
        close(client);
        return;
    }

    unique_ptr<Producer> producer(
        Producer::create(conf, error));
    delete conf;
    if (!producer) {
        send_http(client, 503, "Service Unavailable", "application/json",
                  "{\"error\":\"Kafka unavailable\"}");
        close(client);
        return;
    }

    unique_ptr<Topic> tasks(
        Topic::create(producer.get(), "tasks", nullptr, error));
    unique_ptr<Topic> state_topic(
        Topic::create(producer.get(), "task_state", nullptr, error));
    if (!tasks || !state_topic) {
        send_http(client, 503, "Service Unavailable", "application/json",
                  "{\"error\":\"Kafka unavailable\"}");
        close(client);
        return;
    }

    if (method == "POST" && path == "/compute") {
        string text = extract_json_text(body);
        size_t text_field = body.find("\"text\"");
        size_t text_colon = text_field == string::npos ?
                            string::npos : body.find(':', text_field);
        bool valid_text = text_colon != string::npos;
        if (valid_text) ++text_colon;
        while (valid_text && text_colon < body.size() &&
               isspace(static_cast<unsigned char>(body[text_colon]))) {
            ++text_colon;
        }
        valid_text = valid_text && text_colon < body.size() &&
                     body[text_colon] == '"';
        if (!valid_text) {
            send_http(client, 400, "Bad Request", "application/json",
                      "{\"error\":\"text must be a string\"}");
        } else {
            string id = "task_" + to_string(getpid()) + "_" +
                        to_string(++task_counter);
            string pending =
                "{\"task_id\":\"" + id + "\",\"status\":\"pending\"}";

            producer->produce(
                state_topic.get(), Topic::PARTITION_UA,
                Producer::RK_MSG_COPY,
                pending.data(), pending.size(),
                id.data(), id.size(), nullptr);
            producer->produce(
                tasks.get(), Topic::PARTITION_UA,
                Producer::RK_MSG_COPY,
                text.data(), text.size(),
                id.data(), id.size(), nullptr);
            producer->flush(5000);

            lock_guard<mutex> lock(states_mutex);
            states[id] = pending;
            send_http(client, 202, "Accepted", "application/json",
                      "{\"task_id\":\"" + id +
                      "\",\"status\":\"pending\"}");
        }
    } else if (method == "GET" && path.rfind("/result/", 0) == 0) {
        string id = path.substr(8);
        lock_guard<mutex> lock(states_mutex);
        auto found = states.find(id);
        if (found == states.end()) {
            send_http(client, 404, "Not Found", "application/json",
                      "{\"error\":\"task not found\"}");
        } else {
            string status = json_field(found->second, "status");
            if (status == "completed") {
                send_http(client, 200, "OK", "application/json",
                          "{\"task_id\":\"" + id +
                          "\",\"status\":\"completed\",\"result\":\"" +
                          json_field(found->second, "result") + "\"}");
            } else {
                send_http(client, 200, "OK", "application/json",
                          "{\"task_id\":\"" + id +
                          "\",\"status\":\"" + status + "\"}");
            }
        }
    } else {
        send_http(client, 404, "Not Found", "application/json",
                  "{\"error\":\"not found\"}");
    }
    close(client);
}

int main() {
    ifstream html_file("index.html");
    if (!html_file) {
        cerr << "Cannot open index.html\n";
        return 1;
    }
    ostringstream html;
    html << html_file.rdbuf();
    index_html = html.str();

    thread(consume_states).detach();
    int server = create_server_socket(5000);
    if (server < 0) return 1;

    while (true) {
        int client = accept(server, nullptr, nullptr);
        if (client >= 0)
            thread(handle_client, client).detach();
    }
}
