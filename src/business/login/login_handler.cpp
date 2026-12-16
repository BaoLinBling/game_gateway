#include "business/login/login_handler.h"
#include<chrono>
#include <exception>
#include <string>
#include <utility>
#include <vector>
#include "middleware/monitor/prometheus.h"
#include <openssl/rand.h>

#include "common/logger.h"

namespace
{

// 将密码学安全随机字节转换为十六进制字符串
std::string ToHex(const unsigned char* data, std::size_t size)
{
    static constexpr char kHex[] = "0123456789abcdef";

    std::string result;
    result.resize(size * 2);

    for (std::size_t i = 0; i < size; ++i)
    {
        result[i * 2] = kHex[(data[i] >> 4) & 0x0F];
        result[i * 2 + 1] = kHex[data[i] & 0x0F];
    }

    return result;
}

} // namespace

LoginHandler::LoginHandler(KafkaProducer& kafka)
    : mysql_(MySQLPool::getInstance()),
      kafka_(kafka)
{
}

LoginHandler::LoginResult LoginHandler::Login(
    uint64_t user_id,
    const std::string& phone,
    const std::string& pwd)
{
    LoginResult result;

    // 客户端 UID 不作为认证依据
    (void)user_id;

    if (phone.empty() || pwd.empty())
    {
        result.err = 400;
        return result;
    }

    // 从数据库查询账号凭证，身份以数据库返回的 UID 为准
    UserCredential credential;

    if (!queryUserFromDb(phone, credential))
    {
        result.err = 401;
        return result;
    }

    // 验证密码验证失败时不生成 Token，也不写 Redis
    // 当前兼容数据库中的明文测试密码；
    // 生产环境用安全密码哈希验证
    if (credential.password != pwd)
    {
        SPDLOG_WARN(
            "[LOGIN] password verification failed uid={}",
            credential.user_id);

        result.err = 401;
        return result;
    }

    const uint64_t authenticated_uid = credential.user_id;

    // 为本次成功认证签发新的随机 Token，不复用旧 Token
    std::string token = generateJwt(authenticated_uid);

    if (token.empty())
    {
        SPDLOG_ERROR(
            "[LOGIN] secure token generation failed uid={}",
            authenticated_uid);

        result.err = 500;
        return result;
    }

    result.ok = true;
    result.user_id = authenticated_uid;
    result.jwt = std::move(token);
    result.err = 0;

    return result;
}

bool LoginHandler::queryUserFromDb(
    const std::string& phone,
    UserCredential& credential)
{
    credential = UserCredential{};

    // 使用参数化查询，避免 phone 被解释为 SQL 语句
    // const auto rows = mysql_.queryPrepared(
    //     "SELECT user_id, password "
    //     "FROM user "
    //     "WHERE phone = ? "
    //     "LIMIT 1",
    //     {phone});

    const auto mysql_started_at =std::chrono::steady_clock::now();
    auto rows = [&]() {
        try {
            return mysql_.queryPrepared(
                "SELECT user_id, password "
                "FROM user "
                "WHERE phone = ? "
                "LIMIT 1",
                {phone});
        }
        catch (...) {
            monitor::PrometheusMetrics::Instance()
                .ObserveMySQLQuery(
                    std::chrono::duration<double>(
                        std::chrono::steady_clock::now()
                        - mysql_started_at).count());

            throw;
        }
    }();

    monitor::PrometheusMetrics::Instance()
        .ObserveMySQLQuery(
            std::chrono::duration<double>(
                std::chrono::steady_clock::now()
                - mysql_started_at).count());

    if (rows.empty())
    {
        return false;
    }

    const auto uid_it = rows.front().find("user_id");
    const auto password_it = rows.front().find("password");

    if (uid_it == rows.front().end() ||
        password_it == rows.front().end() ||
        uid_it->second.empty() ||
        password_it->second.empty())
    {
        SPDLOG_ERROR(
            "[LOGIN] database returned incomplete credentials");

        return false;
    }

    try
    {
        std::size_t parsed = 0;

        const unsigned long long parsed_uid =
            std::stoull(uid_it->second, &parsed);

        if (parsed != uid_it->second.size() || parsed_uid == 0)
        {
            return false;
        }

        credential.user_id = static_cast<uint64_t>(parsed_uid);
        credential.password = password_it->second;

        return true;
    }
    catch (const std::exception&)
    {
        SPDLOG_ERROR(
            "[LOGIN] invalid user_id returned from database");

        credential = UserCredential{};
        return false;
    }
}

std::string LoginHandler::generateJwt(uint64_t user_id)
{
    (void)user_id;

    // 32 字节随机数 = 256 位熵；十六进制编码后长度为 64 字符
    unsigned char random_bytes[32]{};

    if (RAND_bytes(
            random_bytes,
            static_cast<int>(sizeof(random_bytes))) != 1)
    {
        return {};
    }

    return ToHex(random_bytes, sizeof(random_bytes));
}