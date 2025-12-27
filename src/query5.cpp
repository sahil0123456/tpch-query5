#include "query5.hpp"
#include <iostream>
#include <fstream>
#include <sstream>
#include <thread>
#include <mutex>
#include <algorithm>
#include <map>
#include <vector>

std::mutex result_mutex;

// Function to parse command line arguments
bool parseArgs(int argc, char* argv[],
               std::string& r_name,
               std::string& start_date,
               std::string& end_date,
               int& num_threads,
               std::string& table_path,
               std::string& result_path) {

    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--r_name") r_name = argv[++i];
        else if (arg == "--start_date") start_date = argv[++i];
        else if (arg == "--end_date") end_date = argv[++i];
        else if (arg == "--threads") num_threads = std::stoi(argv[++i]);
        else if (arg == "--table_path") table_path = argv[++i];
        else if (arg == "--result_path") result_path = argv[++i];
    }
    return true;
}

std::vector<std::string> split(const std::string& line, char delim='|') {
    std::vector<std::string> tokens;
    std::stringstream ss(line);
    std::string item;
    while (std::getline(ss, item, delim))
        tokens.push_back(item);
    return tokens;
}


// Function to read TPCH data from the specified paths
bool readTPCHData(const std::string& table_path,
                  std::vector<std::map<std::string,std::string>>& customer_data,
                  std::vector<std::map<std::string,std::string>>& orders_data,
                  std::vector<std::map<std::string,std::string>>& lineitem_data,
                  std::vector<std::map<std::string,std::string>>& supplier_data,
                  std::vector<std::map<std::string,std::string>>& nation_data,
                  std::vector<std::map<std::string,std::string>>& region_data) {

    std::ifstream file;
    std::string line;

    file.open(table_path + "/customer.tbl");
    while (std::getline(file, line)) {
        auto v = split(line);
        customer_data.push_back({{"c_custkey", v[0]}, {"c_nationkey", v[3]}});
    }
    file.close();

    file.open(table_path + "/orders.tbl");
    while (std::getline(file, line)) {
        auto v = split(line);
        orders_data.push_back({{"o_orderkey", v[0]},
                               {"o_custkey", v[1]},
                               {"o_orderdate", v[4]}});
    }
    file.close();

    file.open(table_path + "/lineitem.tbl");
    while (std::getline(file, line)) {
        auto v = split(line);
        lineitem_data.push_back({{"l_orderkey", v[0]},
                                 {"l_suppkey", v[2]},
                                 {"l_extendedprice", v[5]},
                                 {"l_discount", v[6]}});
    }
    file.close();

    file.open(table_path + "/supplier.tbl");
    while (std::getline(file, line)) {
        auto v = split(line);
        supplier_data.push_back({{"s_suppkey", v[0]}, {"s_nationkey", v[3]}});
    }
    file.close();

    file.open(table_path + "/nation.tbl");
    while (std::getline(file, line)) {
        auto v = split(line);
        nation_data.push_back({{"n_nationkey", v[0]},
                               {"n_name", v[1]},
                               {"n_regionkey", v[2]}});
    }
    file.close();

    file.open(table_path + "/region.tbl");
    while (std::getline(file, line)) {
        auto v = split(line);
        region_data.push_back({{"r_regionkey", v[0]}, {"r_name", v[1]}});
    }
    file.close();

    return true;
}

void worker(int start, int end,
            const std::vector<std::map<std::string,std::string>>& lineitems,
            const std::map<std::string,std::string>& supplier_nation,
            const std::map<std::string,std::string>& nation_region,
            const std::map<std::string,std::string>& nation_name,
            const std::map<std::string,std::string>& order_date,
            const std::string& asia_key,
            const std::string& start_date,
            const std::string& end_date,
            std::map<std::string,double>& local_result) {

    for (int i = start; i < end; i++) {
        auto& l = lineitems[i];

        std::string orderkey = l.at("l_orderkey");
        std::string suppkey  = l.at("l_suppkey");

        if (order_date.at(orderkey) < start_date ||
            order_date.at(orderkey) >= end_date)
            continue;

        std::string nation = supplier_nation.at(suppkey);
        if (nation_region.at(nation) != asia_key)
            continue;

        double price = std::stod(l.at("l_extendedprice"));
        double discount = std::stod(l.at("l_discount"));

        local_result[nation_name.at(nation)] += price * (1 - discount);
    }
}


// Function to execute TPCH Query 5 using multithreading
bool executeQuery5(const std::string& r_name,
                   const std::string& start_date,
                   const std::string& end_date,
                   int num_threads,
                   const std::vector<std::map<std::string,std::string>>& customer_data,
                   const std::vector<std::map<std::string,std::string>>& orders_data,
                   const std::vector<std::map<std::string,std::string>>& lineitem_data,
                   const std::vector<std::map<std::string,std::string>>& supplier_data,
                   const std::vector<std::map<std::string,std::string>>& nation_data,
                   const std::vector<std::map<std::string,std::string>>& region_data,
                   std::map<std::string,double>& results) {

    std::string asia_key;
    for (auto& r : region_data)
        if (r.at("r_name") == r_name)
            asia_key = r.at("r_regionkey");

    std::map<std::string,std::string> nation_region, nation_name;
    for (auto& n : nation_data) {
        nation_region[n.at("n_nationkey")] = n.at("n_regionkey");
        nation_name[n.at("n_nationkey")] = n.at("n_name");
    }

    std::map<std::string,std::string> supplier_nation;
    for (auto& s : supplier_data)
        supplier_nation[s.at("s_suppkey")] = s.at("s_nationkey");

    std::map<std::string,std::string> order_date;
    for (auto& o : orders_data)
        order_date[o.at("o_orderkey")] = o.at("o_orderdate");

    int total = lineitem_data.size();
    int chunk = total / num_threads;

    std::vector<std::thread> threads;
    std::vector<std::map<std::string,double>> local_results(num_threads);

    for (int i = 0; i < num_threads; i++) {
        int start = i * chunk;
        int end = (i == num_threads - 1) ? total : start + chunk;

        threads.emplace_back(worker,
            start, end,
            std::cref(lineitem_data),
            std::cref(supplier_nation),
            std::cref(nation_region),
            std::cref(nation_name),
            std::cref(order_date),
            std::cref(asia_key),
            std::cref(start_date),
            std::cref(end_date),
            std::ref(local_results[i]));
    }

    for (auto& t : threads) t.join();

    for (auto& lr : local_results)
        for (auto& p : lr)
            results[p.first] += p.second;

    return true;
}


// Function to output results to the specified path
bool outputResults(const std::string& result_path,
                   const std::map<std::string,double>& results) {

    std::ofstream out(result_path);
    for (auto& r : results)
        out << r.first << " | " << r.second << "\n";
    out.close();
    return true;
}
