/********************************************
**  模块名称：thread.h
**  模块功能: 线程类
**  模块简述:
**  编 写 人:
**  日    期: 2017.07.25
**  修 改 人:
**  修改日期:
**  修改目的：
**  特别说明:
**  问    题：
*********************************************/
#ifndef THREAD_H
#define THREAD_H

#include <string>

using namespace std;

//--------------------------------------
// CThread 基类
//--------------------------------------


#define MAX_TID_LEN 32


class CThread
{ 
private: 
    pthread_t m_ThreadID;

protected: 
    char m_strTid[MAX_TID_LEN];
    static void* threadFunction(void *pHandle);
    bool  m_shutdown;

public: 
    CThread(); 
    virtual ~CThread();

    // 初始化
    virtual int  init();
    // 执行
    virtual void run(void)=0;
    // 终止线程
    void terminate(void); //Terminate the threa 
    // 启动线程
    bool start(); //Start to execute the thread 
    // 获取线程ID
    pthread_t getThreadID(void){return (m_ThreadID);} 
    // 线程加入
    void join(void); 

    void SetTid( const string& strTid );
    const char* GetTid() { return m_strTid; }

};
#endif  
