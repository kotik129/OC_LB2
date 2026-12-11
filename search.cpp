#include <iostream> 
#include <fstream> 
#include <string> 
#include <vector> 
#include <chrono> 
#include <algorithm> 
#include <cstdlib> 
#include <cstring> 
#include <pthread.h> 
#include <unistd.h> 
 
struct ThreadArg { 
    const std::string* text; 
    const std::string* pattern; 
    size_t begin; 
    size_t end; 
    size_t overlap; 
    std::vector<size_t>* results; 
    pthread_mutex_t* mutex; 
}; 
 
static void search_range(const std::string& text, const std::string& pattern, 
                         size_t begin, size_t end, 
                         std::vector<size_t>& out) 
{ 
    const size_t n = text.size(); 
    const size_t m = pattern.size(); 
    if (m == 0 || end < m || begin >= end) return; 
    if (end > n) end = n; 
    if (begin > end - m) return; 
 
    const size_t last_start = end - m; 
    for (size_t i = begin; i <= last_start; ++i) { 
        bool ok = true; 
        for (size_t j = 0; j < m; ++j) { 
            if (text[i + j] != pattern[j]) { ok = false; break; } 
        } 
        if (ok) out.push_back(i); 
    } 
} 
 
static void* thread_proc(void* param) 
{ 
    ThreadArg* a = (ThreadArg*)param; 
    std::vector<size_t> local; 
    size_t real_end = a->end + a->overlap; 
    if (real_end > a->text->size()) real_end = a->text->size(); 
    search_range(*a->text, *a->pattern, a->begin, real_end, local); 
 
    if (!local.empty()) { 
        pthread_mutex_lock(a->mutex); 
        for (size_t v : local) a->results->push_back(v); 
        pthread_mutex_unlock(a->mutex); 
    } 
    return nullptr; 
} 
 
static std::vector<size_t> search_sequential(const std::string& text, 
                                             const std::string& pattern) 
{ 
    std::vector<size_t> res; 
    search_range(text, pattern, 0, text.size(), res); 
    return res; 
} 
 
static std::vector<size_t> search_parallel(const std::string& text, 
                                           const std::string& pattern, 
                                           size_t total_blocks, 
                                           size_t max_threads) 
{ 
    std::vector<size_t> results; 
    const size_t n = text.size(); 
    const size_t m = pattern.size(); 
    if (m == 0 || n < m) return results; 
 
    if (total_blocks == 0) total_blocks = 1; 
    if (max_threads == 0)  max_threads  = 1; 
    if (total_blocks < max_threads) total_blocks = max_threads; 
 
    std::vector<size_t> bounds(total_blocks + 1); 
    for (size_t k = 0; k <= total_blocks; ++k) 
        bounds[k] = n * k / total_blocks; 
 
    pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER; 
    std::vector<ThreadArg> args(total_blocks); 
 
    size_t launched = 0; 
    while (launched < total_blocks) { 
        size_t batch = total_blocks - launched; 
        if (batch > max_threads) batch = max_threads; 
 
        std::vector<pthread_t> tids(batch); 
        for (size_t k = 0; k < batch; ++k) { 
            size_t idx = launched + k; 
            args[idx].text    = &text; 
            args[idx].pattern = &pattern; 
            args[idx].begin   = bounds[idx]; 
            args[idx].end     = bounds[idx + 1]; 
            args[idx].overlap = (idx + 1 == total_blocks) ? 0 
                                                          : (m > 0 ? m - 1 : 0); 
            args[idx].results = &results; 
            args[idx].mutex   = &mutex; 
            pthread_create(&tids[k], nullptr, thread_proc, &args[idx]); 
        } 
        for (size_t k = 0; k < batch; ++k) 
            pthread_join(tids[k], nullptr); 
 
        launched += batch; 
    } 
 
    pthread_mutex_destroy(&mutex); 
 
    std::sort(results.begin(), results.end()); 
    results.erase(std::unique(results.begin(), results.end()), results.end()); 
    return results; 
} 
 
static double now_ms() 
{ 
    using namespace std::chrono; 
    return duration_cast<duration<double, std::milli>>( 
               steady_clock::now().time_since_epoch()).count(); 
} 
 
static std::string read_file(const std::string& path) 
{ 
    std::ifstream f(path, std::ios::binary); 
    if (!f) { std::cerr << "Не могу открыть файл: " << path << "\n"; std::exit(1); } 
    return std::string((std::istreambuf_iterator<char>(f)), 
                        std::istreambuf_iterator<char>()); 
} 
 
int main(int argc, char** argv) 
{ 
    size_t max_threads = 4; 
    size_t blocks = 0; 
    std::string text_path, pattern; 
 
    for (int i = 1; i < argc; ++i) { 
        std::string a = argv[i]; 
        if      (a == "-t" && i + 1 < argc) max_threads = (size_t)std::stoul(argv[++i]); 
        else if (a == "-b" && i + 1 < argc) blocks      = (size_t)std::stoul(argv[++i]); 
        else if (a == "-f" && i + 1 < argc) text_path   = argv[++i]; 
        else if (a == "-p" && i + 1 < argc) pattern     = argv[++i]; 
        else { std::cerr << "Неизвестный аргумент: " << a << "\n"; return 1; } 
    } 
    if (text_path.empty() || pattern.empty()) { 
        std::cerr << "Использование: " << argv[0] 
                  << " -f <file> -p <pattern> -t <threads> [-b <blocks>]\n"; 
        return 1; 
    } 
 
    std::string text = read_file(text_path); 
    if (blocks == 0) blocks = max_threads; 
 
    std::cout << "PID: " << getpid() 
              << "  text=" << text.size() 
              << "  pattern=" << pattern.size() 
              << "  threads=" << max_threads 
              << "  blocks=" << blocks << "\n"; 
 
    double t0 = now_ms(); 
    std::vector<size_t> r1 = search_sequential(text, pattern); 
    double t1 = now_ms(); 
    double seq_ms = t1 - t0; 
 
    double t2 = now_ms(); 
    std::vector<size_t> r2 = search_parallel(text, pattern, blocks, max_threads); 
    double t3 = now_ms(); 
    double par_ms = t3 - t2; 
 
    bool same = (r1 == r2); 
 
    double speedup    = (par_ms > 0) ? seq_ms / par_ms : 0.0; 
    double efficiency = (speedup > 0 && max_threads > 0) 
                            ? speedup / (double)max_threads : 0.0; 
 
    std::cout << "sequential : " << seq_ms << " ms   matches=" << r1.size() << "\n"; 
    std::cout << "parallel   : " << par_ms << " ms   matches=" << r2.size() 
              << "   " << max_threads << " threads\n"; 
    std::cout << "speedup    : " << speedup << "\n"; 
    std::cout << "efficiency : " << efficiency << "\n"; 
    std::cout << "results equal: " << (same ? "YES" : "NO") << "\n"; 
    return same ? 0 : 2; 
} 