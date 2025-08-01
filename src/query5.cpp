#include "query5.hpp"
#include <iostream>
#include <fstream>
#include <sstream>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <map>
#include <vector>
#include <mutex>
#include <algorithm>
#include <cstdlib>  // for system()
#include <string>

std::string g_table_path; 

// -------------------- Parse Command-Line Arguments --------------------
bool parseArgs(int argc, char* argv[],
               std::string& r_name, std::string& start_date, std::string& end_date,
               int& num_threads, std::string& table_path, std::string& result_path) {
    if (argc < 13) {
        std::cerr << "Usage: --r_name <REGION> --start_date <YYYY-MM-DD> --end_date <YYYY-MM-DD> "
                  << "--threads <N> --table_path <path> --result_path <path>\n";
        return false;
    }
    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--r_name") r_name = argv[++i];
        else if (arg == "--start_date") start_date = argv[++i];
        else if (arg == "--end_date") end_date = argv[++i];
        else if (arg == "--threads") num_threads = std::stoi(argv[++i]);
        else if (arg == "--table_path") table_path = argv[++i];
        else if (arg == "--result_path") result_path = argv[++i];
    }
    return !(r_name.empty() || start_date.empty() || end_date.empty() ||
             num_threads <= 0 || table_path.empty() || result_path.empty());
}

// -------------------- Generic CSV Reader --------------------
bool readCSVtoMap(const std::string& file_path,
                  std::vector<std::map<std::string,std::string>>& table,
                  const std::vector<std::string>& headers) {
    std::ifstream file(file_path);
    if (!file.is_open()) {
        std::cerr << "Cannot open " << file_path << "\n";
        return false;
    }
    std::string line;
    while (std::getline(file, line)) {
        if (line.empty()) continue;
        std::map<std::string,std::string> row;
        std::stringstream ss(line);
        std::string value;
        size_t idx = 0;
        while (std::getline(ss, value, '|') && idx < headers.size()) {
            row[headers[idx]] = value;
            idx++;
        }
        table.push_back(std::move(row));
    }
    return true;
}

// -------------------- Read TPCH Data --------------------
bool readTPCHData(const std::string& table_path,
                  std::vector<std::map<std::string, std::string>>& customer_data,
                  std::vector<std::map<std::string, std::string>>& orders_data,
                  std::vector<std::map<std::string, std::string>>& lineitem_data,
                  std::vector<std::map<std::string, std::string>>& supplier_data,
                  std::vector<std::map<std::string, std::string>>& nation_data,
                  std::vector<std::map<std::string, std::string>>& region_data) {
    return readCSVtoMap(table_path + "/customer.tbl", customer_data,
                        {"C_CUSTKEY","C_NAME","C_ADDRESS","C_NATIONKEY","C_PHONE","C_ACCTBAL","C_MKTSEGMENT","C_COMMENT"}) &&
           readCSVtoMap(table_path + "/orders.tbl", orders_data,
                        {"O_ORDERKEY","O_CUSTKEY","O_ORDERSTATUS","O_TOTALPRICE","O_ORDERDATE","O_ORDERPRIORITY","O_CLERK","O_SHIPPRIORITY","O_COMMENT"}) &&
           readCSVtoMap(table_path + "/supplier.tbl", supplier_data,
                        {"S_SUPPKEY","S_NAME","S_ADDRESS","S_NATIONKEY","S_PHONE","S_ACCTBAL","S_COMMENT"}) &&
           readCSVtoMap(table_path + "/nation.tbl", nation_data,
                        {"N_NATIONKEY","N_NAME","N_REGIONKEY","N_COMMENT"}) &&
           readCSVtoMap(table_path + "/region.tbl", region_data,
                        {"R_REGIONKEY","R_NAME","R_COMMENT"});
}

// -------------------- Execute Query 5 (Streaming + Multi-thread) --------------------
bool executeQuery5(const std::string& r_name, const std::string& start_date, const std::string& end_date, int num_threads,
                   const std::vector<std::map<std::string, std::string>>& customer_data,
                   const std::vector<std::map<std::string, std::string>>& orders_data,
                   const std::vector<std::map<std::string, std::string>>& /*lineitem_data unused*/,
                   const std::vector<std::map<std::string, std::string>>& supplier_data,
                   const std::vector<std::map<std::string, std::string>>& nation_data,
                   const std::vector<std::map<std::string, std::string>>& region_data,
                   std::map<std::string, double>& results)
{
    // Lookup maps
    std::unordered_map<int,int> cust_to_nation;
    for (auto& c : customer_data) cust_to_nation[std::stoi(c.at("C_CUSTKEY"))] = std::stoi(c.at("C_NATIONKEY"));

    std::unordered_map<int,std::string> nation_to_name;
    std::unordered_map<int,int> nation_to_region;
    for (auto& n : nation_data) {
        nation_to_name[std::stoi(n.at("N_NATIONKEY"))] = n.at("N_NAME");
        nation_to_region[std::stoi(n.at("N_NATIONKEY"))] = std::stoi(n.at("N_REGIONKEY"));
    }

    std::unordered_map<int,std::string> region_name;
    for (auto& r : region_data) region_name[std::stoi(r.at("R_REGIONKEY"))] = r.at("R_NAME");

    std::unordered_map<int,int> supp_to_nation;
    for (auto& s : supplier_data) supp_to_nation[std::stoi(s.at("S_SUPPKEY"))] = std::stoi(s.at("S_NATIONKEY"));

    std::unordered_map<int,int> order_to_cust;
    std::unordered_map<int,std::string> order_to_date;
    for (auto& o : orders_data) {
        order_to_cust[std::stoi(o.at("O_ORDERKEY"))] = std::stoi(o.at("O_CUSTKEY"));
        order_to_date[std::stoi(o.at("O_ORDERKEY"))] = o.at("O_ORDERDATE");
    }

    // Nations in r_name region
    std::unordered_set<int> asia_nations;
    for (auto& n : nation_data) {
        if (region_name[nation_to_region[std::stoi(n.at("N_NATIONKEY"))]] == r_name) {
            asia_nations.insert(std::stoi(n.at("N_NATIONKEY")));
        }
    }

    // Prepare lineitem stream
    std::string lineitem_path = g_table_path + "/lineitem.tbl";  // now from CLI param
    std::ifstream fin(lineitem_path);
    if (!fin.is_open()) {
        std::cerr << "Cannot open " << lineitem_path << "\n";
        return false;
    }

    const std::vector<std::string> headers = {
        "L_ORDERKEY","L_PARTKEY","L_SUPPKEY","L_LINENUMBER","L_QUANTITY",
        "L_EXTENDEDPRICE","L_DISCOUNT","L_TAX","L_RETURNFLAG","L_LINESTATUS",
        "L_SHIPDATE","L_COMMITDATE","L_RECEIPTDATE","L_SHIPINSTRUCT","L_SHIPMODE","L_COMMENT"
    };

    const size_t BATCH_SIZE = 200000;
    std::vector<std::map<std::string,std::string>> batch;
    batch.reserve(BATCH_SIZE);

    auto processSlice = [&](size_t startIdx, size_t endIdx,
                            std::unordered_map<std::string,double>& local_result) {
        for (size_t i = startIdx; i < endIdx; i++) {
            auto& li = batch[i];
            int orderkey = std::stoi(li.at("L_ORDERKEY"));

            auto o_it = order_to_cust.find(orderkey);
            if (o_it == order_to_cust.end()) continue;

            auto date_it = order_to_date.find(orderkey);
            if (date_it == order_to_date.end()) continue;

            const std::string& od = date_it->second;
            if (od < start_date || od >= end_date) continue;

            int custkey = o_it->second;
            int cust_nat = cust_to_nation.at(custkey);
            int supp_nat = supp_to_nation.at(std::stoi(li.at("L_SUPPKEY")));

            if (cust_nat != supp_nat) continue;
            if (!asia_nations.count(cust_nat)) continue;

            double revenue = std::stod(li.at("L_EXTENDEDPRICE")) * (1.0 - std::stod(li.at("L_DISCOUNT")));
            local_result[nation_to_name.at(cust_nat)] += revenue;
        }
    };

    auto mergeResults = [&](const std::unordered_map<std::string,double>& local) {
        for (auto& kv : local) results[kv.first] += kv.second;
    };

    // Process batches
    std::string line;
    while (std::getline(fin, line)) {
        if (line.empty()) continue;

        std::map<std::string,std::string> row;
        std::stringstream ss(line);
        std::string value;
        size_t idx = 0;
        while (std::getline(ss, value, '|') && idx < headers.size()) {
            row[headers[idx]] = value;
            idx++;
        }
        batch.push_back(std::move(row));

        if (batch.size() >= BATCH_SIZE) {
            size_t slice_size = batch.size() / num_threads;
            std::vector<std::thread> threads;
            std::vector<std::unordered_map<std::string,double>> thread_results(num_threads);

            for (int t = 0; t < num_threads; t++) {
                size_t start = t * slice_size;
                size_t end = (t == num_threads - 1) ? batch.size() : (t + 1) * slice_size;
                threads.emplace_back(processSlice, start, end, std::ref(thread_results[t]));
            }
            for (auto& th : threads) th.join();
            for (auto& tr : thread_results) mergeResults(tr);
            batch.clear();
        }
    }

    // Remaining rows
    if (!batch.empty()) {
        size_t slice_size = batch.size() / num_threads;
        std::vector<std::thread> threads;
        std::vector<std::unordered_map<std::string,double>> thread_results(num_threads);

        for (int t = 0; t < num_threads; t++) {
            size_t start = t * slice_size;
            size_t end = (t == num_threads - 1) ? batch.size() : (t + 1) * slice_size;
            threads.emplace_back(processSlice, start, end, std::ref(thread_results[t]));
        }
        for (auto& th : threads) th.join();
        for (auto& tr : thread_results) mergeResults(tr);
    }

    return true;
}

// -------------------- Output Results --------------------
bool outputResults(const std::string& result_path, const std::map<std::string, double>& results) {
    // Optional: create parent directory
    size_t pos = result_path.find_last_of('/');
    if (pos != std::string::npos) {
        std::string dir = result_path.substr(0, pos);
        std::string mkdir_cmd = "mkdir -p \"" + dir + "\"";
        std::system(mkdir_cmd.c_str());
    }

    std::ofstream out(result_path);
    if (!out.is_open()) return false;
    for (auto& kv : results) {
        out << kv.first << " | " << kv.second << "\n";
    }
    return true;
}

