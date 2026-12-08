#include <linux/init.h>
#include <linux/kernel.h>
#include <linux/module.h>
#include <linux/fs.h>
#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/uaccess.h>
#include <linux/version.h>

#define DEVICE_NAME "devzero"
#define CLASS_NAME  "devzero_class"

static dev_t dev_num;
static struct cdev devzero_cdev;
static struct class *devzero_class;
static struct device *devzero_device;

static ssize_t devzero_read(struct file *filp, char __user *buf,
                            size_t count, loff_t *ppos)
{
    if (count == 0)
        return 0;

    if (clear_user(buf, count))
        return -EFAULT;

    *ppos += count;

    return count;
}

static const struct file_operations devzero_fops = {
    .owner   = THIS_MODULE,
    .read    = devzero_read,
};

static int __init tsulab_init(void)
{
    int ret;

    pr_info("tsulab: module loading\n");

    ret = alloc_chrdev_region(&dev_num, 0, 1, DEVICE_NAME);
    if (ret < 0) {
        pr_err("tsulab: cannot allocate chrdev region\n");
        return ret;
    }
    pr_info("tsulab: allocated major %d\n", MAJOR(dev_num));

    cdev_init(&devzero_cdev, &devzero_fops);
    devzero_cdev.owner = THIS_MODULE;

    ret = cdev_add(&devzero_cdev, dev_num, 1);
    if (ret) {
        pr_err("tsulab: cdev_add failed\n");
        goto err_region;
    }

#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
    devzero_class = class_create(CLASS_NAME);
#else
    devzero_class = class_create(THIS_MODULE, CLASS_NAME);
#endif
    if (IS_ERR(devzero_class)) {
        pr_err("tsulab: cannot create class\n");
        ret = PTR_ERR(devzero_class);
        goto err_cdev;
    }

    devzero_device = device_create(devzero_class, NULL, dev_num,
                                   NULL, DEVICE_NAME);
    if (IS_ERR(devzero_device)) {
        pr_err("tsulab: cannot create device\n");
        ret = PTR_ERR(devzero_device);
        goto err_class;
    }

    pr_info("tsulab: device /dev/%s created successfully\n", DEVICE_NAME);
    return 0;

err_class:
    class_destroy(devzero_class);
err_cdev:
    cdev_del(&devzero_cdev);
err_region:
    unregister_chrdev_region(dev_num, 1);
    return ret;
}

static void __exit tsulab_exit(void)
{
    pr_info("tsulab: module unloading\n");

    device_destroy(devzero_class, dev_num);
    class_destroy(devzero_class);
    cdev_del(&devzero_cdev);
    unregister_chrdev_region(dev_num, 1);

    pr_info("tsulab: module unloaded\n");
    pr_info("Tomsk State University forever!\n");
}

module_init(tsulab_init);
module_exit(tsulab_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Romanov");
MODULE_DESCRIPTION("Lab 5: /dev/zero imitation");