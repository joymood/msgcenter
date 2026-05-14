/********************************************
 **  模块名称：MsgCenter.cpp
 **  模块功能: 消息分发中心主进程
 **  模块简述:
 消费者工作主线程逻辑如下
 （1） 读取配置文件，建立RocketMQ监听线程
 （2） 订阅特定消息，解析报文头，进行过滤，如果不符合规定，则不进行处理
 （3） 将需要处理的消息插入到内部接收消息队列中
 内部消息主线程逻辑如下：
 （1） 从内部接收消息队列中pop消息
 （2） 解析protobuf格式报文，匹配数据库字段，存储到数据库对应结构体中
 （3） 组装带相应结构体的内部消息发送到发送队列中
 生产者工作主线程逻辑如下：
 （1） 从发送队列中pop消息
 （2） 根据指令将结构体转换为对应的Json报文
 （3） 发送Json报文到对应RocketMQ的Topic中
 **  编 写 人: lzw978
 **  日    期: 2017.07.25
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#include "pool.h"
#include "thread.h"
#include "threadgroup.h"
#include "publicfuc.h"

#include "log.h"
#include "msg.h"
#include "msgdealer.h"

#include "DefaultMQPushConsumer.h"
#include "DefaultMQProducer.h"
#include "MockMqMsgListener.h"
#include "MqMsgSend.h"
#include "MySQLDBPool.h"
#include "servicedb.h"
#include "SubscribeAuth.h"
#include "common.h"

using namespace std;
using namespace rocketmq;
using namespace multidb;
TpsReportService g_tps;
char szDbSchema[32];

//加载缓存数据
int loadData()
{
	int iRet = 0;
	servicedb sdb(DB_NUM0, false);
	servicedb sdb2(DB_NUM2, false);

	if (!sdb.isValid())
	{
		LOG_ERROR("connection is invalid.");
		return -1;
	}
	
	
	iRet = sdb2.LoadBaseCode();
	if (iRet < 0)
	{
		LOG_ERROR("Mainthead loop LoadBaseCode error");
		return -1;
	}
	// 加载organ_id集合
	iRet = sdb.LoadOrganIdList();
	if (iRet < 0)
	{
		LOG_ERROR("Mainthead loop LoadOrganIdList error");
		return -1;
	}
	// 加载community_id集合
	iRet = sdb.LoadCommunityIdList();
	if (iRet < 0)
	{
		LOG_ERROR("Mainthead loop LoadCommunityIdList error");
		return -1;
	}

	return 0;
}

int main(int argc, char *argv[])
{
	// MQ消费者线程配置信息
	int iState = 0; 					 // 配置文件获取结果
	char szRecvNmServer[64 + 1] = { 0 }; // MQ消费者Nameserver
	char szRecvInstance[32 + 1] = { 0 }; // MQ消费者Instance
	char szRecvGroup[64 + 1]	= { 0 }; // MQ消费者Group
	char szRecvTopic[64 + 1]	= { 0 }; // MQ消费者订阅的Topic
	char szRecvTags[256 + 1]	= { 0 }; // MQ消费者过滤Tag
	char szThreadMinNum[32 + 1] = { 0 }; // MQ消费者最小线程数
	char szThreadMaxNum[32 + 1] = { 0 }; // MQ消费者最大线程数
	// MQ生产者线程配置信息
	char szSendNmServer[64 + 1] = { 0 }; // MQ生产者Nameserver
	char szSendInstance[32 + 1] = { 0 }; // MQ生产者Instance
	char szSendGroup[64 + 1]	= { 0 }; // MQ生产者Group
	// 处理线程数信息
	char szDealMsgMaxNum[32 + 1] = { 0 }; // 内部消息处理线程最大值
	char szSendMsgMaxNum[32 + 1] = { 0 }; // 发送MQ消息处理线程最大值
	// 数据库配置信息
	char szDbConnString[128 + 1] = { 0 }; // 数据库连接串
	char szDbLinkNum[6 + 1] 	 = { 0 }; // 数据库连接数
	// 日志路径
	char szLogPath[128 + 1] = { 0 };	  // 日志路径
	int  iRet = 0;
	const char *pFileName = NULL;


	//获取配置文件路径
	pFileName=getenv("MSGCENTER_CONFIG");
	if (pFileName == NULL)
	{
		// 如果获取不到，取当前运行路径下配置文件
		pFileName = "MsgCenterConfig.conf";
	}

	printf("config file path [%s]\n", pFileName);

	// 读取配置文件内容
	publicFuc::GetHXConfig(pFileName, szLogPath 	 , "MSG_CENTER_LOGPATH"    , &iState);
	// MQ消费者线程配置信息
	publicFuc::GetHXConfig(pFileName, szRecvNmServer , "RECV_MQ_NAME_SERVER"   , &iState);
	publicFuc::GetHXConfig(pFileName, szRecvInstance , "RECV_MQ_INSTANCE_NAME" , &iState);
	publicFuc::GetHXConfig(pFileName, szRecvGroup	 , "RECV_MQ_GROUP"		   , &iState);
	publicFuc::GetHXConfig(pFileName, szRecvTopic	 , "RECV_MQ_TOPIC"		   , &iState);
	publicFuc::GetHXConfig(pFileName, szRecvTags	 , "RECV_MQ_TAGS"		   , &iState);
	publicFuc::GetHXConfig(pFileName, szThreadMinNum , "RECV_MQ_THREAD_MIN_NUM", &iState);
	publicFuc::GetHXConfig(pFileName, szThreadMaxNum , "RECV_MQ_THREAD_MAX_NUM", &iState);
	// MQ生产者线程配置信息
	publicFuc::GetHXConfig(pFileName, szSendNmServer , "SEND_MQ_NAME_SERVER"   , &iState);
	publicFuc::GetHXConfig(pFileName, szSendInstance , "SEND_MQ_INSTANCE_NAME" , &iState);
	publicFuc::GetHXConfig(pFileName, szSendGroup	 , "SEND_MQ_GROUP"		   , &iState);
	// 内部消息队列线程数配置信息
	publicFuc::GetHXConfig(pFileName, szDealMsgMaxNum, "DEAL_MSG_THREAD_MAX_NUM", &iState);
	publicFuc::GetHXConfig(pFileName, szSendMsgMaxNum, "SEND_MSG_THREAD_MAX_NUM", &iState);
	// 数据库配置信息
	publicFuc::GetHXConfig(pFileName, szDbSchema	 , "MYSQL_DB_SCHEMA"	 , &iState);
	publicFuc::GetHXConfig(pFileName, szDbLinkNum	 , "MYSQL_DB_LINK_NUMS"  , &iState);
	publicFuc::GetHXConfig(pFileName, szDbConnString , "MYSQL_DB_CONN_STRING", &iState);
	if( iState < 0)
	{
		perror("ERROR: Config File option is null!\n");
		return -1;
	}
	// 初始化日志信息
	string strLogname = "MsgCenterServerLog"; // 日志名称
	int iLogFileSize = 2048;				// 日志大小
	bool result = Log::get_instance()->init(strLogname.c_str(), szLogPath, iLogFileSize);
	if (false == result)
	{
		perror("ERROR: Init MsgCenterSeverLog fail.\n");
		return -1;
	}

	// DEBUG 打印参数值信息
	LOG_DEBUG("Init RecvMq: Nameserver=[%s] Group=[%s] Topic=[%s] Instance=[%s] MinNum=[%s] MaxNum=[%s]",
		szRecvNmServer, szRecvGroup, szRecvTopic, szRecvInstance, szThreadMinNum, szThreadMaxNum);

	LOG_DEBUG("Init SendMq: Nameserver=[%s] Group=[%s] Instance=[%s] DealMsgNum=[%s] SendMsgNum=[%s]",
		szSendNmServer, szSendGroup, szSendInstance, szDealMsgMaxNum, szSendMsgMaxNum);

	LOG_DEBUG("Init DB: dbschema=[%s]	Init Log: LogPath[%s]", szDbSchema, szLogPath);

	// 初始化数据库连接池
	try
	{
		bool succ = MySQLDBPool::GetMySQLPool()->InitPool(DB_NUM0, szDbConnString, atoi(szDbLinkNum), szDbSchema);
		int  conns = MySQLDBPool::GetMySQLPool()->Size(DB_NUM0);

		// 数据库连接失败
		if (atoi(szDbLinkNum) != conns || !succ)
		{
			MySQLDBPool::GetMySQLPool()->ReleaseAll();
			LOG_ERROR("Connect Mysql Db pool error!");
			return -1;
		}
	}
	catch(sql::SQLException &e)
	{
		perror("ERROR: Connect DB init error! SQLException\n");
		LOG_ERROR("Connect MySQL DB ERROR! ErrCode=[%d] ErrMsg=[%s]", e.getErrorCode(), e.what());
		return -1;
	}
	catch(...)
	{
		LOG_ERROR("Connect MySQL DB Unknown ERROR!");
		return -1;
	}


    LOG_DEBUG("start to init subscrbe auth, timestamp[%s]", publicFuc::getCurrentTime().c_str());
	// 初始化订阅鉴权缓存
    if (!SubscribeAuth::getInstance()->init())
    {
        LOG_ERROR("subscribe auth init() failed");
        return -1;
    }

    LOG_DEBUG("end init subscrbe auth, timestamp[%s]", publicFuc::getCurrentTime().c_str());

    //SubscribeAuth::getInstance()->print();
    
	// MQ消费者配置信息
	string strRecvNmServer = szRecvNmServer;
	string strRecvInstance = szRecvInstance;
	string strRecvGroup    = szRecvGroup;
	string strRecvTopic    = szRecvTopic;
	string strRecvTags	   = szRecvTags;
	int iRecvThreadMinNum  = atoi(szThreadMinNum);
	int iRecvThreadMaxNum  = atoi(szThreadMaxNum);
	if(strRecvTags.empty())
	{
		strRecvTags = "*"; // 过滤项如果为空,默认不过滤
	}
	// MQ生产者配置信息
	string strSendNmServer = szSendNmServer;
	string strSendInstance = szSendInstance;
	string strSendGroup    = szSendGroup;
	// 工作线程数量
	int iDealMsgThreadMaxNum = atoi(szDealMsgMaxNum);
	int iSendMsgThreadMaxNum = atoi(szSendMsgMaxNum);

	// 工作线程1： MQ消费者线程 begin
	DefaultMQPushConsumer consumer(strRecvGroup);
	// 设置nameserver
	consumer.setNamesrvAddr(strRecvNmServer);
	// 设置实例名称
	consumer.setInstanceName(strRecvInstance);
	// 设置消息模式
	consumer.setMessageModel(CLUSTERING);
	// 设置topic订阅过滤
	consumer.subscribe(strRecvTopic, strRecvTags);
	// 设置消息消费位置
	consumer.setConsumeFromWhere(CONSUME_FROM_LAST_OFFSET); // 设置从最后一条记录读取
	// 设置线程数
	//consumer.setConsumeThreadMin(iRecvThreadMinNum); // 最小线程数
	consumer.setConsumeThreadCount(iRecvThreadMaxNum); // 最大线程数


	// 初始化消息发送处理对象
	SendMsgToMq *pSendHandler = NULL;
	pSendHandler = new SendMsgToMq(strSendNmServer, strSendGroup, strSendInstance);

	iRet = pSendHandler->init();
	if( iRet < 0)
	{
		perror("ERROR: Send Work thread init fail...\n");
		LOG_ERROR("Init MQ producer fail");
		consumer.shutdown();
		return -1;
	}

	// 初始化消息处理对象
	MsgDealer *pDealer = new MsgDealer(pSendHandler);
	
	// 注册监听
	MockMsgListener* listener = new MockMsgListener(pDealer);
	consumer.registerMessageListener(listener);
	g_tps.start();
	// 启动获取消息
	LOG_DEBUG("MQ consumer begin work");
	try
	{
		consumer.start();
	}
	catch(...)
	{
		LOG_ERROR("Start Mq consumer error");
		delete pDealer;
		delete pSendHandler;
		delete listener;
		return -1;
	}
	// 工作线程1 end

	// 主线程定时刷新数据
	while(1)
	{
		sleep(180);
		//loadData();
	}


	// 关闭资源
	consumer.shutdown();
	delete pDealer;
	delete pSendHandler;
	delete listener;

	return 0;
}

