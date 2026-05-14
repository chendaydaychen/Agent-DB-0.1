//
// Created by zwx on 4/2/26.
//

#ifndef KV_API_H
#define KV_API_H


#include <string>
#include <cstdint>

namespace server
{
    enum class Rc {
        OK = 0,
        NOT_FOUND,
        ABORT,
        ERROR
    };

    // 你现有 txn_man / txn context 的薄包装
    struct TxnHandle {
        void *impl {nullptr};   // 指向你的 txn_man*
        uint64_t id {0};
    };

    bool init_engine();   // main 启动时调用一次

    Rc begin_txn(TxnHandle &h);
    Rc begin_tree_txn(TxnHandle &h);
    Rc get(TxnHandle &h, const std::string &key, std::string &value_out);
    Rc put(TxnHandle &h, const std::string &key, const std::string &value);
    Rc tree_create_branch(TxnHandle &h, uint32_t parent_branch_id, uint32_t &branch_id_out);
    Rc tree_get(TxnHandle &h, uint32_t branch_id, const std::string &key, std::string &value_out);
    Rc tree_get_strict(TxnHandle &h, uint32_t branch_id, const std::string &key, std::string &value_out);
    Rc tree_put(TxnHandle &h, uint32_t branch_id, const std::string &key, const std::string &value);
    Rc tree_select_winner(TxnHandle &h, uint32_t branch_id);
    Rc commit(TxnHandle &h);
    Rc tree_commit(TxnHandle &h);
    Rc abort_txn(TxnHandle &h);
}

#endif //KV_API_H
