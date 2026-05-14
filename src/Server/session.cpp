//
// Created by zwx on 4/3/26.
//

#include "session.h"
#include "server.h"
#include "kv_api.h"

#include <unistd.h>
#include <sstream>
#include <vector>
#include <algorithm>

namespace
{

    static std::vector<std::string> split_ws(const std::string &s) {
        std::istringstream iss(s);
        std::vector<std::string> v;
        std::string t;
        while (iss >> t) v.push_back(t);
        return v;
    }

    static std::string upper(std::string s) {
        std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c){ return (char)std::toupper(c); });
        return s;
    }

    static bool parse_u32(const std::string &s, uint32_t &value_out) {
        try {
            size_t pos = 0;
            unsigned long v = std::stoul(s, &pos, 10);
            if (pos != s.size()) return false;
            value_out = static_cast<uint32_t>(v);
            return true;
        } catch (...) {
            return false;
        }
    }

}

namespace server
{
    void handle_client(int client_fd) {
        TxnHandle tx{};
        bool in_txn = false;
        bool tree_mode = false;

        send_all(client_fd, "WELCOME DataAgentDB\n");

        while (true) {
            bool ok = false;
            std::string line = read_line(client_fd, ok);
            if (!ok) {
                // 断连兜底
                if (in_txn) {
                    abort_txn(tx);
                    in_txn = false;
                    tree_mode = false;
                }
                break;
            }

            auto parts = split_ws(line);
            if (parts.empty()) {
                send_all(client_fd, "ERR EMPTY_CMD\n");
                continue;
            }

            std::string cmd = upper(parts[0]);

            if (cmd == "START") {
                if (in_txn) {
                    send_all(client_fd, "ERR TXN_ALREADY_STARTED\n");
                    continue;
                }
                auto rc = begin_txn(tx);
                if (rc == Rc::OK) {
                    in_txn = true;
                    tree_mode = false;
                    send_all(client_fd, "OK TXN " + std::to_string(tx.id) + "\n");
                } else {
                    send_all(client_fd, "ERR START_FAIL\n");
                }
            } else if (cmd == "TSTART") {
                if (in_txn) {
                    send_all(client_fd, "ERR TXN_ALREADY_STARTED\n");
                    continue;
                }
                auto rc = begin_tree_txn(tx);
                if (rc == Rc::OK) {
                    in_txn = true;
                    tree_mode = true;
                    send_all(client_fd, "OK TREE_TXN " + std::to_string(tx.id) + " ROOT 0\n");
                } else {
                    send_all(client_fd, "ERR TSTART_FAIL\n");
                }
            } else if (cmd == "GET") {
                if (!in_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_TXN\n");
                    continue;
                }
                if (tree_mode) {
                    send_all(client_fd, "ERR TREE_TXN_USE_TGET\n");
                    continue;
                }
                if (parts.size() != 2) {
                    send_all(client_fd, "ERR USAGE GET <key>\n");
                    continue;
                }
                std::string val;
                auto rc = get(tx, parts[1], val);
                if (rc == Rc::OK) send_all(client_fd, "OK VALUE " + val + "\n");
                else if (rc == Rc::NOT_FOUND) send_all(client_fd, "ERR NOT_FOUND\n");
                else if (rc == Rc::ABORT) { in_txn = false; send_all(client_fd, "ERR ABORT\n"); }
                else send_all(client_fd, "ERR GET_FAIL\n");
            } else if (cmd == "PUT") {
                if (!in_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_TXN\n");
                    continue;
                }
                if (tree_mode) {
                    send_all(client_fd, "ERR TREE_TXN_USE_TPUT\n");
                    continue;
                }
                if (parts.size() < 3) {
                    send_all(client_fd, "ERR USAGE PUT <key> <value>\n");
                    continue;
                }
                auto pos1 = line.find(' ');
                auto pos2 = (pos1 == std::string::npos) ? std::string::npos : line.find(' ', pos1 + 1);
                std::string key = parts[1];
                std::string value = (pos2 == std::string::npos) ? "" : line.substr(pos2 + 1);

                auto rc = put(tx, key, value);
                if (rc == Rc::OK) send_all(client_fd, "OK\n");
                else if (rc == Rc::ABORT) { in_txn = false; send_all(client_fd, "ERR ABORT\n"); }
                else send_all(client_fd, "ERR PUT_FAIL\n");
            } else if (cmd == "COMMIT") {
                if (!in_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_TXN\n");
                    continue;
                }
                if (tree_mode) {
                    send_all(client_fd, "ERR TREE_TXN_USE_TCOMMIT\n");
                    continue;
                }
                auto rc = commit(tx);
                in_txn = false;
                tree_mode = false;
                if (rc == Rc::OK) send_all(client_fd, "OK COMMIT\n");
                else if (rc == Rc::ABORT) send_all(client_fd, "ERR ABORT\n");
                else send_all(client_fd, "ERR COMMIT_FAIL\n");
            } else if (cmd == "TBRANCH") {
                if (!in_txn || !tree_mode) {
                    send_all(client_fd, "ERR NO_ACTIVE_TREE_TXN\n");
                    continue;
                }
                if (parts.size() != 2) {
                    send_all(client_fd, "ERR USAGE TBRANCH <parent_branch_id>\n");
                    continue;
                }
                uint32_t parent_branch_id = 0;
                if (!parse_u32(parts[1], parent_branch_id)) {
                    send_all(client_fd, "ERR BAD_BRANCH_ID\n");
                    continue;
                }
                uint32_t branch_id = 0;
                auto rc = tree_create_branch(tx, parent_branch_id, branch_id);
                if (rc == Rc::OK) send_all(client_fd, "OK BRANCH " + std::to_string(branch_id) + "\n");
                else if (rc == Rc::ABORT) { in_txn = false; tree_mode = false; send_all(client_fd, "ERR ABORT\n"); }
                else send_all(client_fd, "ERR TBRANCH_FAIL\n");
            } else if (cmd == "TGET" || cmd == "TGETS") {
                if (!in_txn || !tree_mode) {
                    send_all(client_fd, "ERR NO_ACTIVE_TREE_TXN\n");
                    continue;
                }
                if (parts.size() != 3) {
                    send_all(client_fd, "ERR USAGE TGET/TGETS <branch_id> <key>\n");
                    continue;
                }
                uint32_t branch_id = 0;
                if (!parse_u32(parts[1], branch_id)) {
                    send_all(client_fd, "ERR BAD_BRANCH_ID\n");
                    continue;
                }
                std::string val;
                auto rc = (cmd == "TGETS")
                    ? tree_get_strict(tx, branch_id, parts[2], val)
                    : tree_get(tx, branch_id, parts[2], val);
                if (rc == Rc::OK) send_all(client_fd, "OK VALUE " + val + "\n");
                else if (rc == Rc::ABORT) { in_txn = false; tree_mode = false; send_all(client_fd, "ERR ABORT\n"); }
                else send_all(client_fd, cmd == "TGETS" ? "ERR TGETS_FAIL\n" : "ERR TGET_FAIL\n");
            } else if (cmd == "TPUT") {
                if (!in_txn || !tree_mode) {
                    send_all(client_fd, "ERR NO_ACTIVE_TREE_TXN\n");
                    continue;
                }
                if (parts.size() < 4) {
                    send_all(client_fd, "ERR USAGE TPUT <branch_id> <key> <value>\n");
                    continue;
                }
                uint32_t branch_id = 0;
                if (!parse_u32(parts[1], branch_id)) {
                    send_all(client_fd, "ERR BAD_BRANCH_ID\n");
                    continue;
                }
                auto pos1 = line.find(' ');
                auto pos2 = (pos1 == std::string::npos) ? std::string::npos : line.find(' ', pos1 + 1);
                auto pos3 = (pos2 == std::string::npos) ? std::string::npos : line.find(' ', pos2 + 1);
                std::string key = parts[2];
                std::string value = (pos3 == std::string::npos) ? "" : line.substr(pos3 + 1);
                auto rc = tree_put(tx, branch_id, key, value);
                if (rc == Rc::OK) send_all(client_fd, "OK\n");
                else if (rc == Rc::ABORT) { in_txn = false; tree_mode = false; send_all(client_fd, "ERR ABORT\n"); }
                else send_all(client_fd, "ERR TPUT_FAIL\n");
            } else if (cmd == "TWINNER") {
                if (!in_txn || !tree_mode) {
                    send_all(client_fd, "ERR NO_ACTIVE_TREE_TXN\n");
                    continue;
                }
                if (parts.size() != 2) {
                    send_all(client_fd, "ERR USAGE TWINNER <branch_id>\n");
                    continue;
                }
                uint32_t branch_id = 0;
                if (!parse_u32(parts[1], branch_id)) {
                    send_all(client_fd, "ERR BAD_BRANCH_ID\n");
                    continue;
                }
                auto rc = tree_select_winner(tx, branch_id);
                if (rc == Rc::OK) send_all(client_fd, "OK WINNER\n");
                else if (rc == Rc::ABORT) { in_txn = false; tree_mode = false; send_all(client_fd, "ERR ABORT\n"); }
                else send_all(client_fd, "ERR TWINNER_FAIL\n");
            } else if (cmd == "TCOMMIT") {
                if (!in_txn || !tree_mode) {
                    send_all(client_fd, "ERR NO_ACTIVE_TREE_TXN\n");
                    continue;
                }
                auto rc = tree_commit(tx);
                in_txn = false;
                tree_mode = false;
                if (rc == Rc::OK) send_all(client_fd, "OK COMMIT\n");
                else if (rc == Rc::ABORT) send_all(client_fd, "ERR ABORT\n");
                else send_all(client_fd, "ERR TCOMMIT_FAIL\n");
            } else if (cmd == "ABORT") {
                if (!in_txn) {
                    send_all(client_fd, "ERR NO_ACTIVE_TXN\n");
                    continue;
                }
                (void)abort_txn(tx);
                in_txn = false;
                tree_mode = false;
                send_all(client_fd, "OK ABORT\n");
            } else if (cmd == "END" || cmd == "QUIT" || cmd == "EXIT") {
                if (in_txn) {
                    abort_txn(tx);
                    in_txn = false;
                    tree_mode = false;
                }
                send_all(client_fd, "BYE\n");
                break;
            } else {
                send_all(client_fd, "ERR BAD_CMD\n");
            }
        }
    }
}
