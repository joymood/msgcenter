#ifndef ___PUBLIC_IT_H___  
#define ___PUBLIC_IT_H___  

#include <string>
#include <vector>

#define PUSH_HANDLE_BATCH_MAX 1000	//定向推送，批量取数据条数

#define FIELD_TYPE_NIL			-1	// 没有设置此字段
#define FIELD_TYPE_ORGAN		0	// 组织机构
#define FIELD_TYPE_COMMUNITY	1	// 项目

#define AREA_CODE_REL			1	// 数据分域有关联表

using namespace std;

struct CacheChunk 
{
    char *memory;
    size_t size;
    CacheChunk()
    {
        memory = (char *)malloc(1);
        size = 0;
    }
    ~CacheChunk()
    {
        free(memory);
        memory = NULL;
        size = 0;
    }
};

void convertToStr(const vector<long> &source, string &sQuery);
void split(const string& str, vector<string> &vec, char sep = ',');

//对文件内容base64处理
int fileContentBase64(string& filename,string& content);

//通过http GET请求下载
int download(const string url, CacheChunk &chunk);

  

#endif // ___PUBLIC_IT_H___  

