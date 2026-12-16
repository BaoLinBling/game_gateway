#pragma once

#include <cstdint>
#include <string>

#include "middleware/kafka/kafka_producer.h"
#include "middleware/mysql/mysql_pool.h"

class LoginHandler
{
public:
struct LoginResult
{
bool ok = false;
uint64_t user_id = 0;
std::string jwt;
int err = 0;
};

explicit LoginHandler(KafkaProducer& kafka);

LoginResult Login(
    uint64_t user_id,
    const std::string& phone,
    const std::string& pwd);

private:
struct UserCredential
{
uint64_t user_id = 0;
std::string password;
};

bool queryUserFromDb(
    const std::string& phone,
    UserCredential& credential);

// 生成 256 位密码学安全随机不透明 Token
std::string generateJwt(uint64_t user_id);

private:
MySQLPool& mysql_;
KafkaProducer& kafka_;
};