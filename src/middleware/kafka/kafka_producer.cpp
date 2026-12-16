#include "middleware/kafka/kafka_producer.h"

#include "common/config_manager.h"

#include <librdkafka/rdkafka.h>

#include <cstring>

namespace
{

constexpr const char* DEFAULT_BROKERS =
"deploy_kafka:9092";

constexpr const char* DEFAULT_TOPIC =
"gateway_logs";

}

KafkaProducer::KafkaProducer()
: producer_(nullptr),
topic_(nullptr),
available_(false)
{
if (!fallback_file_.is_open())
{
fallback_file_.open(
"gateway_fallback.log",
std::ios::app);
}

init();

}

KafkaProducer::~KafkaProducer()
{
if (topic_)
{
rd_kafka_topic_destroy(
static_cast<rd_kafka_topic_t*>(topic_));

    topic_ = nullptr;
}

if (producer_)
{
    rd_kafka_flush(
        static_cast<rd_kafka_t*>(producer_),
        1000);

    rd_kafka_destroy(
        static_cast<rd_kafka_t*>(producer_));

    producer_ = nullptr;
}

if (fallback_file_.is_open())
{
    fallback_file_.close();
}

}

void KafkaProducer::init()
{
char errstr[512] = {};

/*
 * Kafka 配置统一从 ConfigManager 获取：
 * dev.yaml->ConfigManager->KafkaConfig->KafkaProducer
 */
KafkaConfig kafka_config =
    ConfigManager::instance()
        .getKafkaConfig();

const std::string& brokers =
    kafka_config.bootstrap_servers.empty()
        ? std::string(DEFAULT_BROKERS)
        : kafka_config.bootstrap_servers;

const std::string& topic =
    kafka_config.topic.empty()
        ? std::string(DEFAULT_TOPIC)
        : kafka_config.topic;

rd_kafka_conf_t* conf =
    rd_kafka_conf_new();

if (!conf)
{
    available_ = false;
    return;
}

if (!rd_kafka_conf_set(
        conf,
        "acks",
        "1",
        errstr,
        sizeof(errstr)))
{
    /*
     * 配置成功
     */
}

if (!rd_kafka_conf_set(
        conf,
        "bootstrap.servers",
        brokers.c_str(),
        errstr,
        sizeof(errstr)))
{
    /*
     * broker 地址配置成功
     */
}
else
{
    available_ = false;

    rd_kafka_conf_destroy(conf);

    return;
}

rd_kafka_t* rk =
    rd_kafka_new(
        RD_KAFKA_PRODUCER,
        conf,
        errstr,
        sizeof(errstr));

if (!rk)
{
    available_ = false;
    return;
}

rd_kafka_topic_t* rkt =
    rd_kafka_topic_new(
        rk,
        topic.c_str(),
        nullptr);

if (!rkt)
{
    rd_kafka_destroy(rk);

    available_ = false;

    return;
}

producer_ = rk;

topic_ = rkt;

available_ = true;

}

void KafkaProducer::fallback(
const std::string& msg)
{
if (fallback_file_.is_open())
{
fallback_file_
<< msg
<< std::endl;
}
}

void KafkaProducer::send(
const std::string& msg)
{
if (!available_)
{
fallback(msg);
return;
}

int ret =
    rd_kafka_produce(
        static_cast<rd_kafka_topic_t*>(
            topic_),
        RD_KAFKA_PARTITION_UA,
        RD_KAFKA_MSG_F_COPY,
        (void*)msg.data(),
        msg.size(),
        nullptr,
        0,
        nullptr);

if (ret == -1)
{
    fallback(msg);
}
else
{
    rd_kafka_poll(
        static_cast<rd_kafka_t*>(
            producer_),
        0);
}

}