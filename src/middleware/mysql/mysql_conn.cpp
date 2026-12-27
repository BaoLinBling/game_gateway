#include "middleware/mysql/mysql_conn.h"
#include <algorithm>
#include <cstring>
#include <memory>

MySQLConn::MySQLConn() {
    conn_ = mysql_init(nullptr);
}

MySQLConn::~MySQLConn() {
    if (conn_) {
        mysql_close(conn_);
    }
}


//Connect

bool MySQLConn::connect(const std::string& host,
                        int port,
                        const std::string& user,
                        const std::string& pwd,
                        const std::string& db) {
    if (!conn_)
    {
        return false;
    }

    if (!mysql_real_connect(
            conn_,
            host.c_str(),
            user.c_str(),
            pwd.c_str(),
            db.c_str(),
            port,
            nullptr,
            0))
    {
        fprintf(
            stderr,
            "[MySQLConn] mysql_real_connect failed "
            "host=%s port=%d user=%s db=%s error=%s\n",
            host.c_str(),
            port,
            user.c_str(),
            db.c_str(),
            mysql_error(conn_));

        return false;
    }

    return true;
}

bool MySQLConn::exec(const std::string& sql) {
    return mysql_query(conn_, sql.c_str()) == 0;
}

std::vector<std::map<std::string, std::string>> MySQLConn::query(const std::string& sql) {
    std::vector<std::map<std::string, std::string>> res;

    if (mysql_query(conn_, sql.c_str()) != 0) return res;

    MYSQL_RES* result = mysql_store_result(conn_);
    if (!result) return res;

    int num_fields = mysql_num_fields(result);
    MYSQL_FIELD* fields = mysql_fetch_fields(result);

    MYSQL_ROW row;
    while ((row = mysql_fetch_row(result))) {
        std::map<std::string, std::string> m;
        for (int i = 0; i < num_fields; i++) {
            m[fields[i].name] = row[i] ? row[i] : "";
        }
        res.push_back(m);
    }

    mysql_free_result(result);
    return res;
}


bool MySQLConn::execPrepared(
    const std::string& sql,
    const std::vector<std::string>& params)
{
    if (!conn_ || sql.empty()) return false;

    MYSQL_STMT* raw_stmt = mysql_stmt_init(conn_);
    if (!raw_stmt) return false;
    std::unique_ptr<MYSQL_STMT, decltype(&mysql_stmt_close)> stmt(
        raw_stmt, mysql_stmt_close);

    if (mysql_stmt_prepare(stmt.get(), sql.data(),
            static_cast<unsigned long>(sql.size())) != 0 ||
        mysql_stmt_param_count(stmt.get()) != params.size()) {
        return false;
    }

    std::vector<MYSQL_BIND> bindings(params.size());
    std::vector<unsigned long> lengths(params.size());
    for (std::size_t i = 0; i < params.size(); ++i) {
        std::memset(&bindings[i], 0, sizeof(MYSQL_BIND));
        lengths[i] = static_cast<unsigned long>(params[i].size());
        bindings[i].buffer_type = MYSQL_TYPE_STRING;
        bindings[i].buffer = const_cast<char*>(params[i].data());
        bindings[i].buffer_length = lengths[i];
        bindings[i].length = &lengths[i];
    }
    if (!bindings.empty() &&
        mysql_stmt_bind_param(stmt.get(), bindings.data()) != 0) {
        return false;
    }
    return mysql_stmt_execute(stmt.get()) == 0;
}

std::vector<std::map<std::string, std::string>>
MySQLConn::queryPrepared(
    const std::string& sql,
    const std::vector<std::string>& params)
{
    using Result =
        std::vector<std::map<std::string, std::string>>;

    Result rows;

    if (!conn_ || sql.empty())
    {
        return rows;
    }

    MYSQL_STMT* raw_stmt = mysql_stmt_init(conn_);
    if (!raw_stmt)
    {
        return rows;
    }

    const auto close_stmt = [](MYSQL_STMT* stmt)
    {
        if (stmt)
        {
            mysql_stmt_close(stmt);
        }
    };

    std::unique_ptr<MYSQL_STMT, decltype(close_stmt)>
        stmt(raw_stmt, close_stmt);

    if (mysql_stmt_prepare(
            stmt.get(),
            sql.data(),
            static_cast<unsigned long>(sql.size())) != 0)
    {
        return rows;
    }

    if (mysql_stmt_param_count(stmt.get()) != params.size())
    {
        return rows;
    }

    std::vector<MYSQL_BIND> param_bindings(params.size());
    std::vector<unsigned long> param_lengths(params.size());

    for (std::size_t i = 0; i < params.size(); ++i)
    {
        std::memset(&param_bindings[i], 0, sizeof(MYSQL_BIND));

        param_lengths[i] =
            static_cast<unsigned long>(params[i].size());

        param_bindings[i].buffer_type = MYSQL_TYPE_STRING;
        param_bindings[i].buffer =
            const_cast<char*>(params[i].data());
        param_bindings[i].buffer_length = param_lengths[i];
        param_bindings[i].length = &param_lengths[i];
    }

    if (!param_bindings.empty() &&
        mysql_stmt_bind_param(
            stmt.get(),
            param_bindings.data()) != 0)
    {
        return rows;
    }

    if (mysql_stmt_execute(stmt.get()) != 0)
    {
        return rows;
    }

    MYSQL_RES* metadata = mysql_stmt_result_metadata(stmt.get());
    if (!metadata)
    {
        // 当前接口面向 SELECT 查询；无结果集时返回空结果
        return rows;
    }

    std::unique_ptr<MYSQL_RES, decltype(&mysql_free_result)>
        result_metadata(metadata, mysql_free_result);

    const unsigned int field_count =
        mysql_num_fields(metadata);

    MYSQL_FIELD* fields = mysql_fetch_fields(metadata);

    constexpr unsigned long kInitialBufferSize = 4096;

    std::vector<std::vector<char>> buffers(
        field_count,
        std::vector<char>(kInitialBufferSize));

    std::vector<unsigned long> lengths(field_count);
    std::vector<my_bool> is_null(field_count);
    std::vector<my_bool> errors(field_count);
    std::vector<MYSQL_BIND> result_bindings(field_count);

    for (unsigned int i = 0; i < field_count; ++i)
    {
        std::memset(&result_bindings[i], 0, sizeof(MYSQL_BIND));

        result_bindings[i].buffer_type = MYSQL_TYPE_STRING;
        result_bindings[i].buffer = buffers[i].data();
        result_bindings[i].buffer_length =
            static_cast<unsigned long>(buffers[i].size());
        result_bindings[i].length = &lengths[i];
        result_bindings[i].is_null = &is_null[i];
        result_bindings[i].error = &errors[i];
    }

    if (mysql_stmt_bind_result(
            stmt.get(),
            result_bindings.data()) != 0)
    {
        return {};
    }

    if (mysql_stmt_store_result(stmt.get()) != 0)
    {
        return {};
    }

    for (;;)
    {
        const int fetch_result = mysql_stmt_fetch(stmt.get());

        if (fetch_result == MYSQL_NO_DATA)
        {
            break;
        }

        // 不接受被截断的字段，避免将不完整结果交给认证逻辑
        if (fetch_result != 0)
        {
            return {};
        }

        std::map<std::string, std::string> row;

        for (unsigned int i = 0; i < field_count; ++i)
        {
            if (is_null[i])
            {
                row[fields[i].name] = "";
                continue;
            }

            if (errors[i] || lengths[i] > buffers[i].size())
            {
                return {};
            }

            row[fields[i].name] =
                std::string(buffers[i].data(), lengths[i]);
        }

        rows.push_back(std::move(row));
    }

    return rows;
}


void MySQLConn::setLastUsed(time_t t) {
    last_used_ = t;
}

time_t MySQLConn::getLastUsed() const {
    return last_used_;
}
