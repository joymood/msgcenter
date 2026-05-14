/********************************************
 **  模块名称：msg.cpp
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


#include "msg.h"

Msg::Msg() : m_iCmdID(-1), m_iMsgLen(0), m_pMsg(NULL)
{
}

Msg::~Msg()
{
    if(NULL != m_pMsg)
    {
        delete[] m_pMsg;
        m_pMsg = NULL;
    }
}

void Msg::setCmdID(int iCmdId)
{
    m_iCmdID = iCmdId;
}
int Msg::getCmdID()
{
    return m_iCmdID;
}

/*

void Msg::setMsgLen(int iMsgLen)
{
    m_iMsgLen = iMsgLen;
}
int Msg::getMsgLen() const
{
    return m_iMsgLen;
}

void Msg::setMsgBody(const char* pMsgbody, int iMsgLen)
{
    if(iMsgLen > 0)
    {
        if( NULL != m_pMsg)
        {
            delete[] m_pMsg;
        }

        m_pMsg = new char[iMsgLen];
        if(NULL == m_pMsg)
        {
            return ;
        }
        memset(m_pMsg, 0, iMsgLen);
        // 赋值
        memcpy(m_pMsg, pMsgbody, iMsgLen);
    }
}

const char* Msg::getMsgBody()
{
    return m_pMsg;
}
*/

void Msg::setMsgBody(const string &body)
{
    m_body.assign(body);
}

string Msg::getMsgBody()
{
    return m_body;
}

// 设置/获取数据主键信息
void Msg::setKeyId(const string& strKeyId)
{
    m_strKeyId = strKeyId;
}
string Msg::getKeyId() const
{
    return m_strKeyId;
}

// 设置/获取数据分域
void Msg::setDataArea(const string& strDataArea)
{
    m_strDataArea = strDataArea;
}
string Msg::getDataArea() const
{
    return m_strDataArea;
}

// 设置/获取变更类型
void Msg::setChgType(const string& strChgType)
{
    m_strChgType = strChgType;
}
string Msg::getChgType() const
{
    return m_strChgType;
}

void Msg::setAreaCodeList(set<string>& areaCodeSet)
{
	m_areaCodeList.clear();
	if(!areaCodeSet.empty())
	{	
		m_areaCodeList.swap(areaCodeSet);
	}
}

const set<string>& Msg::getAreaCodeList() const
{
	return m_areaCodeList;
}

