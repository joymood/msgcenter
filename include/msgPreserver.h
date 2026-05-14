/********************************************
 **  模块名称：msgPreserver.h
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

#ifndef __MSG_PRESERVER_H__
#define __MSG_PRESERVER_H__

#include <stdio.h>
#include "datatypes.h"
#include "log.h"
#include "messageInfo.h"

using namespace std;

class MsgPreserver
{
    public:
		//获取实例
		static MsgPreserver* getInstance();

		//初始化ICE客户端
        bool init(const char* configName,const bool saveMsgSwitch);
		//销毁ICE客户端
		int destory();
		
		//保存消息到数据库
		int saveMessage(const string& msgId, const string& baseCode, const string& tag, long msgOrganId, const string& msgBody);	

		//更新推送信息到数据库
		int updateDirectPushInfo(::Ice::Long subScribeId,::Ice::Int pushFlag, ::Ice::Long completeTime);

	private:
		//默认构造函数
		MsgPreserver(){}
		//析构函数
        ~MsgPreserver();

		//防止对象被拷贝和赋值
		MsgPreserver(const MsgPreserver&);
		MsgPreserver& operator=(const MsgPreserver&);
    private:
		//ice配置完整路径文件名
        string m_iceConfFile;
		
		//message ice客户端代理
		segi::masterdatasvr::messageinfo::MessageInfoIPrx m_pMessageProxy;	

		//定向推送ice客户端代理
		segi::masterdatasvr::messageinfo::DirectPushInfoIPrx m_pDirectPushProxy;	
		
		//实例
		static MsgPreserver* m_pInstance;

		bool m_saveMsgSwitch;		 //保存消息开关
};

#endif


