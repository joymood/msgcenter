/********************************************
 **  模块名称：publicIt.cpp
 **  模块功能:
 **  模块简述:
 **  编 写 人: 
 **  日    期: 2019-12-13
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/
#include <unistd.h>
#include <sys/stat.h>
#include "publicIt.h"
#include "log.h"
#include "curl/curl.h"
#include "CBase64.h"


//vector-->string
void convertToStr(const vector<long> &source, string &sQuery)
{
    if(source.empty())
    {
        return;
    }

	std::stringstream oss;	
	for(auto &item : source)
	{
		oss << "," << to_string(item);
	}
	
	sQuery = oss.str().c_str() + 1;
}

// 字符串分割
void split(const string &str, vector<string> &vec, char sep)
{
    if(str.empty())
    {
        return;
    }
    
    size_t start = 0;
    size_t end;

    while(string::npos != (end = str.find(sep, start)))
    {
        string sub = str.substr(start, end - start);
        if(!sub.empty())
        { 
            vec.push_back(sub);
        }

        start = end + 1;
    }

    if(start < str.size())
    {
        vec.push_back(str.substr(start));
    }
}

//对文件内容base64处理
int fileContentBase64(string& filename,string& content)
{
	int nRet = 0;
	struct stat buf;
	
	nRet = stat(filename.c_str(), &buf);
	if(nRet != 0)
	{
		LOG_ERROR("file exception filename=[%s]",filename.c_str());
		return nRet;
	}
		
	if(buf.st_size <= 0)
	{
		LOG_ERROR("file content null filename=[%s]",filename.c_str());
		return -1;
	}
	
	FILE *fp = fopen(filename.c_str(),"rb");
	if(fp == NULL)
	{
		LOG_ERROR("open file failed filename=[%s]",filename.c_str());
		return -2;
	}   
	
	char *mem = (char *)malloc(buf.st_size);
	if(mem == NULL)
	{
		LOG_ERROR("malloc failed");
		fclose(fp);
		return -3;
	}
	
	fread(mem,sizeof(char),buf.st_size,fp);
	fclose(fp);
		
	CBase64::Encode((const unsigned char *)mem, (unsigned long)buf.st_size, content);
	free(mem);
	
	return 0;
}

static size_t writeCacheCallback(void *ptr, size_t size, size_t nmemb, void *data)
{
    size_t realsize = size * nmemb;
    struct CacheChunk *mem = (struct CacheChunk *)data;
	
    mem->memory = (char *)realloc(mem->memory, mem->size + realsize + 1);
    if (mem->memory) 
    {
        memcpy(&(mem->memory[mem->size]), ptr, realsize);
        mem->size += realsize;
        mem->memory[mem->size] = 0;
    }
	
    return realsize;
}

int download(const string url, CacheChunk &chunk)
{
	int nRet = -1;
    CURL *pCurl = NULL;
    pCurl = curl_easy_init();

    if( NULL == pCurl)
    {
    	LOG_ERROR("curl_easy_init failed!");
        return nRet;
    }
	
    curl_easy_setopt(pCurl, CURLOPT_TIMEOUT, 5L);//请求超时时长
    curl_easy_setopt(pCurl, CURLOPT_CONNECTTIMEOUT, 10L); //连接超时时长 
    curl_easy_setopt(pCurl, CURLOPT_FOLLOWLOCATION, 1L);//允许重定向
    curl_easy_setopt(pCurl, CURLOPT_HEADER, 0L);  //若启用，会将头文件的信息作为数据流输出
    curl_easy_setopt(pCurl, CURLOPT_WRITEFUNCTION, writeCacheCallback);  //得到请求结果后的回调函数
    curl_easy_setopt(pCurl, CURLOPT_WRITEDATA, &chunk);
    curl_easy_setopt(pCurl, CURLOPT_NOSIGNAL, 1L); //关闭中断信号响应
    curl_easy_setopt(pCurl, CURLOPT_VERBOSE, 0L); //启用时会汇报所有的信息
    curl_easy_setopt(pCurl, CURLOPT_URL, url.c_str() ); //需要获取的URL地址

    curl_slist *pList = NULL;
    //pList = curl_slist_append(pList,"Accept-Encoding:gzip, deflate, sdch"); 
    pList = curl_slist_append(pList,"Accept-Language:zh-CN,zh;q=0.8"); 
    pList = curl_slist_append(pList,"Connection:keep-alive");
    curl_easy_setopt(pCurl, CURLOPT_HTTPHEADER, pList); 

    CURLcode res = curl_easy_perform(pCurl);  //执行请求
	if (res == CURLE_OK)
	{
		long res_code = 0;
		res = curl_easy_getinfo(pCurl, CURLINFO_RESPONSE_CODE, &res_code);
		if(( res == CURLE_OK ) && (res_code == 200 || res_code == 201))
		{
			nRet = 0;
		}	
	}
	else
	{
		LOG_ERROR("curl_easy_perform failed!");
	}
	
    curl_slist_free_all(pList); 
    curl_easy_cleanup(pCurl);
    
    return nRet;
}


