/********************************************
 **  模块名称：msg.h
 **  模块功能:
 **  模块简述: 内部消息类,用于内部消息队列消息传递
 **  编 写 人: lzw978
 **  日    期: 2017.07.25
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/
#ifndef __GENERAL_NAME_SERVER_MSG_H__
#define __GENERAL_NAME_SERVER_MSG_H__
#include <string>
#include <set>
#include <vector>
#include <string.h>

using namespace std;

class Msg
{
    public:
        Msg();
        virtual ~Msg();

        // 设置/获取指令集
        void setCmdID(int iCmdId);
        int  getCmdID();

        // 设置/获取报文长度
        //void setMsgLen(int iMsgLen);
        //int  getMsgLen() const;

        // 设置/获取报文体
        //void setMsgBody(const char* pMsgbody, int iMsgLen);
        // 设置/获取报文体
        void setMsgBody(const string &body);
        string getMsgBody();
        //const char* getMsgBody();

        // 设置/获取数据主键信息
        void setKeyId(const string& strKeyId);
        string getKeyId() const;

        // 设置/获取数据分域
        void setDataArea(const string& strDataArea);
        string getDataArea() const;

        // 设置/获取变更类型
        void setChgType(const string& strChgType);
        string getChgType() const;

		void setAreaCodeList(set<string>& areaCodeSet);
		const set<string>& getAreaCodeList() const;

    private:
        int    m_iCmdID;      // 指令集
        int    m_iMsgLen;     // 报文长度
        string m_strDataArea; // 数据分域
        string m_strKeyId;    // 数据的主键信息
        string m_strChgType;  // 变更类型
        char*  m_pMsg;        // 报文体
        string m_body;        //
        set<string> m_areaCodeList; // 订阅的areaCodeList
};

#endif
