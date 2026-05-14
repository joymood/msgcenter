/********************************************
 **  模块名称：msgPreserver.cpp
 **  模块功能:
 **  模块简述: 保存MQ消息到数据库
 **  编 写 人: huangwenhao
 **  日    期: 2019-05-10
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/

#include <stdio.h>
#include "sstream"
#include "datatypes.h"
#include "log.h"
#include "msgPreserver.h"
#include "IceExt_IceClientUtil.h"

using namespace IceExt;

MsgPreserver* MsgPreserver::m_pInstance = NULL;

MsgPreserver::~MsgPreserver()
{
	destory();
}

//获取实例
MsgPreserver* MsgPreserver::getInstance()
{
    if (NULL == m_pInstance)
    {
        m_pInstance = new MsgPreserver();
    }
    return m_pInstance;
}

//初始化ICE客户端
bool MsgPreserver::init(const char* configName,const bool saveMsgSwitch)
{
    LOG_INFO("ENTER");
    //拼接配置文件路径
    m_iceConfFile = string(configName);
    m_saveMsgSwitch = saveMsgSwitch;

	if(!m_iceConfFile.empty() && *(m_iceConfFile.rbegin()) == '/')
	{
		//去掉配置文件最后的'/'字符
		m_iceConfFile = m_iceConfFile.substr(0,m_iceConfFile.length()-1);
	}
	
    LOG_INFO("m_iceConfFile=[%s] saveMsgSwitch=[%d]", m_iceConfFile.c_str(),m_saveMsgSwitch);

    try 
    {
        //初始化客户端，获取代理
        IceClientUtil::GetInstance()->initialize(0, NULL, m_iceConfFile.c_str());

        if (m_saveMsgSwitch)
        {
            string messageIdStr="segi.masterdatasvr.messageinfo.MessageInfoI";
            Ice::ObjectPrx pMsgPrx = IceClientUtil::GetInstance()->stringToProxy(messageIdStr);            
            m_pMessageProxy = segi::masterdatasvr::messageinfo::MessageInfoIPrx::checkedCast(pMsgPrx);
        }

        string directPushIdStr="segi.masterdatasvr.messageinfo.DirectPushInfoI";
        Ice::ObjectPrx pDirectPushPrx = IceClientUtil::GetInstance()->stringToProxy(directPushIdStr);            
        m_pDirectPushProxy = segi::masterdatasvr::messageinfo::DirectPushInfoIPrx::checkedCast(pDirectPushPrx);
    }
    catch (const Ice::Exception & ex)
    {
        ostringstream s;
        s << ex;
        LOG_ERROR("exception=[%s]", s.str().c_str());
        return false;
    }
    catch (const char * msg)
    {
        LOG_ERROR("unknown exception=[%s]", msg);
        return false;
    }
    
    if ((m_saveMsgSwitch && !m_pMessageProxy) || !m_pDirectPushProxy)
    {
        LOG_ERROR("initialize ice client fail");
        return false;
    }

    LOG_INFO("LEAVE");
    return true;
}

//销毁ICE客户端
int MsgPreserver::destory()
{
    if (!m_pMessageProxy)
    {
        IceClientUtil::GetInstance()->destroy();
        m_pMessageProxy = NULL;
    }
    
    return SYS_ERR_SUCCESS;
}

//保存消息到数据库
int MsgPreserver::saveMessage(const string& msgId, const string& baseCode, const string& tag, long msgOrganId, const string& msgBody)
{
    try
    {
        segi::masterdatasvr::messageinfo::commonRespInfo respInfo = m_pMessageProxy->saveMessage(msgId,baseCode,tag, msgOrganId,msgBody);
        if (0 != respInfo.code)
        {
            LOG_ERROR("saveMessage fail errorMsg=[%s]", respInfo.message.c_str());
            return SYS_ERR_FAILED;
        }
    }
    catch (const Ice::Exception& ex)
    {
        ostringstream s;
        s << ex;
        LOG_ERROR("exception=[%s]", s.str().c_str());
        return SYS_ERR_FAILED;
    }
    catch (const char * msg)
    {
        LOG_ERROR("unknown exception=[%s]", msg);
        return SYS_ERR_FAILED;
    }

    return SYS_ERR_SUCCESS;
}

//更新推送信息到数据库
int MsgPreserver::updateDirectPushInfo(long subScribeId, int pushFlag, long completeTime)
{
    try
    {
        segi::masterdatasvr::messageinfo::commonRespInfo respInfo = m_pDirectPushProxy->updateDirectPushInfo(subScribeId,pushFlag,completeTime);
        if (0 != respInfo.code)
        {
            LOG_ERROR("updateDirectPushInfo fail errorMsg=[%s]", respInfo.message.c_str());
            return SYS_ERR_FAILED;
        }
    }
    catch (const Ice::Exception& ex)
    {
        ostringstream s;
        s << ex;
        LOG_ERROR("exception=[%s]", s.str().c_str());
        return SYS_ERR_FAILED;
    }
    catch (const char * msg)
    {
        LOG_ERROR("unknown exception=[%s]", msg);
        return SYS_ERR_FAILED;
    }

    return SYS_ERR_SUCCESS;
}

