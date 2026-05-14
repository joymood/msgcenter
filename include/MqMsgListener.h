/********************************************
 **  模块名称：MqMsgListener.h
 **  模块功能: 初始化RocketMQ连接，监听MQ消息收取
 **  模块简述:
 **  编 写 人: lzw978
 **  日    期: 2017.07.25
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/

#ifndef __MQMSG_LISTENER_H__
#define __MQMSG_LISTENER_H__

#include <unistd.h>
#include "msg.h"
#include "pool.h"
#include "DefaultMQPushConsumer.h"
#include "MQMessageListener.h"
#include "msgdealer.h"


typedef Pool<Msg*, true> MsgQueue;

using namespace rocketmq;
class MsgListener : public MessageListenerOrderly
{
    public:
        MsgListener(MsgDealer *dealer);
        ~MsgListener();

        // 收取RocketMQ消息
        virtual ConsumeStatus consumeMessage(const std::vector<MQMessageExt>& msgs);

        // 根据最后一个分隔符获取字符串值
        string getTagsValue(const string& strTags, const string& delim);

        // 判断表名是否在指定范围 存在true, 不存在false
        bool checkTableName(const string& strTabName);

		// 检查消息是否合法
        bool checkMqMessage(const MQMessageExt &msg);
		
        // 获取指令宏
        int getCommndID(const string& strTabName, int nEventType);

    private:
        vector<string> vecSubscirbeTab;
		MsgDealer *m_pDealer;
        //MsgQueue &m_recvQue;   // 接收处理队列
};

#endif
