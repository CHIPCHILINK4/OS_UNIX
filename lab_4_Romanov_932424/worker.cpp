#include <librdkafka/rdkafkacpp.h>
#include <openssl/evp.h>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <chrono>
#include <thread>
#include <cstdlib>
#include <memory>
#include <csignal> 

using namespace std;
using namespace RdKafka;

volatile sig_atomic_t shutdown_flag = 0;

void sigterm_handler(int signo) {
    shutdown_flag = 1;
}

void setup_signal_handler() {
    struct sigaction sa;
    sa.sa_handler = sigterm_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; 
    sigaction(SIGTERM, &sa, nullptr);
    sigaction(SIGINT, &sa, nullptr);  
}

string sha256(const string& text) {
    unsigned char digest[EVP_MAX_MD_SIZE]; unsigned int length = 0;
    EVP_MD_CTX* context = EVP_MD_CTX_new();
    if (!context) return {};
    bool ok = EVP_DigestInit_ex(context, EVP_sha256(), nullptr) == 1 && EVP_DigestUpdate(context, text.data(), text.size()) == 1 && EVP_DigestFinal_ex(context, digest, &length) == 1;
    EVP_MD_CTX_free(context);
    if (!ok) return {};
    ostringstream output; output << hex << setfill('0');
    for (unsigned int i = 0; i < length; ++i) output << setw(2) << static_cast<unsigned int>(digest[i]);
    return output.str();
}

class DeliveryCallback : public DeliveryReportCb {
public:
    void dr_cb(Message& message) override {
        if (message.err()) {
            cerr << "Kafka delivery failed: " << message.errstr() << '\n';
        }
    }
};

string kafka_bootstrap() {
    const char* value = getenv("KAFKA_BOOTSTRAP");
    return value ? value : "kafka:9092";
}

bool produce(Producer& producer, Topic& topic,
            const string& key, const string& value) {
    ErrorCode error = producer.produce(
        &topic, Topic::PARTITION_UA,
        Producer::RK_MSG_COPY,
        const_cast<char*>(value.data()), value.size(),
        key.data(), key.size(), nullptr);
    producer.poll(0);
    return error == ERR_NO_ERROR;
}

int main() {
    setup_signal_handler();

    DeliveryCallback delivery;
    string bootstrap = kafka_bootstrap();

    Conf* consumer_conf = Conf::create(Conf::CONF_GLOBAL);
    string error;
    if (consumer_conf->set("bootstrap.servers", bootstrap, error) != Conf::CONF_OK ||
        consumer_conf->set("group.id", "sha256-workers", error) != Conf::CONF_OK ||
        consumer_conf->set("auto.offset.reset", "earliest", error) != Conf::CONF_OK ||
        consumer_conf->set("enable.auto.commit", "false", error) != Conf::CONF_OK) {
        cerr << "Kafka consumer configuration failed: " << error << '\n';
        return 1;
    }
    unique_ptr<KafkaConsumer> consumer(KafkaConsumer::create(consumer_conf, error));
    delete consumer_conf;
    if (!consumer) {
        cerr << "Kafka consumer creation failed: " << error << '\n';
        return 1;
    }
    Conf* producer_conf = Conf::create(Conf::CONF_GLOBAL);
    if (producer_conf->set("bootstrap.servers", bootstrap, error) != Conf::CONF_OK ||
        producer_conf->set("dr_cb", &delivery, error) != Conf::CONF_OK ||
        producer_conf->set("acks", "all", error) != Conf::CONF_OK) {
        cerr << "Kafka producer configuration failed: " << error << '\n';
        return 1;
    }
    unique_ptr<Producer> producer(Producer::create(producer_conf, error));
    delete producer_conf;
    if (!producer) {
        cerr << "Kafka producer creation failed: " << error << '\n';
        return 1;
    }
    unique_ptr<Topic> state_topic(Topic::create(producer.get(), "task_state", nullptr, error));
    if (!state_topic) {
        cerr << "Kafka state topic creation failed: " << error << '\n';
        return 1;
    }

    if (consumer->subscribe({"tasks"}) != ERR_NO_ERROR) {
        cerr << "Kafka subscribe failed\n";
        return 1;
    }

    cout << "[Worker] Запущен. Ожидание задач (PID: " << getpid() << ")..." << endl;

    while (!shutdown_flag) {
        unique_ptr<Message> message(consumer->consume(1000)); 
        if (message->err() == ERR__PARTITION_EOF ||
            message->err() == ERR__TIMED_OUT) continue;
        if (message->err()) {
            cerr << "Kafka consume failed: " << message->errstr() << '\n';
            this_thread::sleep_for(chrono::seconds(1));
            continue;
        }
        if (!message->key()) continue;
        string id = *message->key();
        string text(static_cast<const char*>(message->payload()), message->len());
        cout << "[Worker] Обработка задачи: " << id << endl;
        string processing = "{\"task_id\":\"" + id + "\",\"status\":\"processing\"}";
        produce(*producer, *state_topic, id, processing);
        
        this_thread::sleep_for(chrono::seconds(1)); 
        
        if (shutdown_flag) break; 

        string result = sha256(text);
        string completed = "{\"task_id\":\"" + id + "\",\"status\":\"completed\",\"result\":\"" + result + "\"}";
        produce(*producer, *state_topic, id, completed);
        consumer->commitAsync(message.get());
        cout << "[Worker] Задача " << id << " завершена." << endl;
    }
    cout << "\n[Worker] Получен сигнал. Корректное завершение работы..." << endl;
    producer->flush(5000); 
    consumer->close();

    cout << "[Worker] Ресурсы освобождены. Выход." << endl;
    return 0;
}