/********************************************
 **  模块名称：MqMsgListener.cpp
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
#include "MqMsgListener.h"
#include "EntryProtocol.pb.h"
#include "publicfuc.h"
#include "datatypes.h"
#include "datacache.h"
#include "SubscribeAuth.h"
#include "log.h"

using namespace std;
using namespace com;
using namespace alibaba;
using namespace otter;
using namespace canal;
using namespace protocol;

MsgListener::MsgListener(MsgDealer *dealer): m_pDealer(dealer)
{
    // 初始化订阅表名集合
    vecSubscirbeTab.clear();
	
	vecSubscirbeTab.push_back(TABLE_MAIN_DATA_CONFIG_AREA);
	vecSubscirbeTab.push_back(TABLE_MAIN_DATA_CONFIG_FIELD);
	vecSubscirbeTab.push_back(TABLE_MAIN_DATA_CONFIG_REL);
	vecSubscirbeTab.push_back(TABLE_ORGAN_REL);
	vecSubscirbeTab.push_back(TABLE_MAIN_DATA_AREA);
    vecSubscirbeTab.push_back(TABLE_MAIN_SUBSCRIBE);
    vecSubscirbeTab.push_back(TABLE_MAIN_DRIVE_SYSTEM);
    vecSubscirbeTab.push_back(TABLE_ORGAN);
    vecSubscirbeTab.push_back(TABLE_COMMUNITY);
    vecSubscirbeTab.push_back(TABLE_POSITION);
    vecSubscirbeTab.push_back(TABLE_AREA);
    vecSubscirbeTab.push_back(TABLE_BUILD);
    vecSubscirbeTab.push_back(TABLE_UNIT);
    vecSubscirbeTab.push_back(TABLE_HOUSE);
    vecSubscirbeTab.push_back(TABLE_USER);
    vecSubscirbeTab.push_back(TABLE_CUSTOMER);
    vecSubscirbeTab.push_back(TABLE_RELATION);
    vecSubscirbeTab.push_back(TABLE_CARPARK);
    vecSubscirbeTab.push_back(TABLE_EQUIPMENT);
    vecSubscirbeTab.push_back(TABLE_ORGCOMREL);
    vecSubscirbeTab.push_back(TABLE_CUSTAREA);
    vecSubscirbeTab.push_back(TABLE_CARPLACE);
    vecSubscirbeTab.push_back(TABLE_CUSTCAR_REL);
    vecSubscirbeTab.push_back(TABLE_JOBTITLE);
    //vecSubscirbeTab.push_back(TABLE_APPUSER);
    vecSubscirbeTab.push_back(TABLE_PARKING_EQUIP);
    vecSubscirbeTab.push_back(TABLE_PARKING_EQUIP_AUTH);
    vecSubscirbeTab.push_back(TABLE_PARKING_CARD_REL);
    vecSubscirbeTab.push_back(TABLE_PARKING_CARD_DEF);
    vecSubscirbeTab.push_back(TABLE_EQUIP_TYPE);
    vecSubscirbeTab.push_back(TABLE_EQUIP_ATTR);
    vecSubscirbeTab.push_back(TABLE_EQUIP_ATTR_VAL);
    vecSubscirbeTab.push_back(TABLE_EQUIP_INST);
    vecSubscirbeTab.push_back(TABLE_EQUIP_INST_ATTR);
    vecSubscirbeTab.push_back(TABLE_EQUIP_INST_REL);
    vecSubscirbeTab.push_back(TABLE_DOOR);
    vecSubscirbeTab.push_back(TABLE_DOOR_AUTH);
    vecSubscirbeTab.push_back(TABLE_USERAREA_REL);
    vecSubscirbeTab.push_back(TABLE_CAR_INF);
    //vecSubscirbeTab.push_back(TABLE_CUST_LIFT_REL);
    //vecSubscirbeTab.push_back(TABLE_EMP_LIFT_REL);
    //vecSubscirbeTab.push_back(TABLE_EMP_DOOR_REL);
    vecSubscirbeTab.push_back(TABLE_PLACE_AREA);
    vecSubscirbeTab.push_back(TABLE_PRAKING_LANE);
    vecSubscirbeTab.push_back(TABLE_PARKING_DOOR);
    vecSubscirbeTab.push_back(TABLE_EQUIP_ATTR_VAL_REL);
    vecSubscirbeTab.push_back(TABLE_EQUIP_ATTR_REL);
    vecSubscirbeTab.push_back(TABLE_PARKING_CARD);
    vecSubscirbeTab.push_back(TABLE_PARKING_CARD_TYPE_AUTH);
    vecSubscirbeTab.push_back(TABLE_PARKING_SENTRY);
    vecSubscirbeTab.push_back(TABLE_EQUIP_TEMPLATE_ATTR);
    vecSubscirbeTab.push_back(TABLE_EQUIP_THRESHOLD_ATTR);
	//vecSubscirbeTab.push_back(TABLE_CARD_TYPE_PARKING_REL);
	vecSubscirbeTab.push_back(TABLE_FLOOR);
    vecSubscirbeTab.push_back(TABLE_RES_LEASE);
    vecSubscirbeTab.push_back(TABLE_ACCT_ITEM_TYPE);
    vecSubscirbeTab.push_back(TABLE_FEE_GROUP_TYPE);
    vecSubscirbeTab.push_back(TABLE_FEE_ITEM_TYPE);
    vecSubscirbeTab.push_back(TABLE_BILL_ACCT_FEE_ITEM);
    vecSubscirbeTab.push_back(TABLE_REGION);
    vecSubscirbeTab.push_back(TABLE_PERSON_BLACK_WHITE);
	vecSubscirbeTab.push_back(TABLE_BLANK);
	vecSubscirbeTab.push_back(TABLE_PUBAREA);
	vecSubscirbeTab.push_back(TABLE_FIELD);
	vecSubscirbeTab.push_back(TABLE_BILLBOARD);
	vecSubscirbeTab.push_back(TABLE_DOOR_ADMINUSER_ACCESS);
	vecSubscirbeTab.push_back(TABLE_DOOR_USER_ACCESS_FULL);
	vecSubscirbeTab.push_back(TABLE_CUST_VISIT_LOG);
	vecSubscirbeTab.push_back(TABLE_POST);
	vecSubscirbeTab.push_back(TABLE_USER_POST_REL);
	vecSubscirbeTab.push_back(TABLE_EQUIPMENT_ATTR_ORGAN_REL);
	vecSubscirbeTab.push_back(TABLE_EQUIPMENT_ORGAN_REL);
}

MsgListener::~MsgListener()
{
}

ConsumeStatus MsgListener::consumeMessage(const std::vector<MQMessageExt>& msgs)
{
    // 记录消费一次消息所需时间
    time_t begin = time(NULL);
    LOG_INFO("queue size [%d]", msgs.size());

    std::vector<MQMessageExt>::const_iterator it = msgs.begin();  
    for (; it != msgs.end(); ++it)
    {
        if (!checkMqMessage(*it))
        {
            continue;
        }
        
        // 解析消息
        Entry entryMsg;
        entryMsg.ParseFromString(it->getBody());

        // 获取表名(转换为小写)
        string strTableName = publicFuc::toLower(entryMsg.header().tablename());

		// 处理实时订阅信息
		SubscribeAuth::getInstance()->deal(strTableName,entryMsg);
		
        // 通过表名和事件类型获取命令宏
        int nCmdID = getCommndID(strTableName, entryMsg.header().eventtype());
        if(nCmdID < 0 && !SubscribeAuth::getInstance()->checkConfigArea(strTableName))
        {
            // 指令小于0,表明该表不需要处理,跳过
            LOG_INFO("not need deal table [%s] ", strTableName.c_str());
            continue;
        }

        // 创建新消息插入到内部接收队列中
        Msg *pRecvMsg = new Msg();
        pRecvMsg->setCmdID(nCmdID);
        pRecvMsg->setMsgBody(it->getBody());

        // 消息处理
        int iRet = m_pDealer->processMsg(pRecvMsg);
		delete pRecvMsg;

		if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
		{
			LOG_ERROR("process msg failed, nCmdID[%d]", nCmdID);
			return RECONSUME_LATER;
		}
		
		if(SubscribeAuth::getInstance()->checkDataCache())
		{
			//处理走配置的数据分域
			iRet = m_pDealer->dealConfigArea(strTableName,entryMsg);
			if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
			{
				LOG_ERROR("deal config area failed, strTableName=[%s]", strTableName.c_str());
				return RECONSUME_LATER;
			}
		}	
    }
    time_t end = time(NULL);
    int spent = double(end - begin);
    if(spent >= 10)
    {
        LOG_WARN("spent too much time [%ds]", spent);
    }
    return CONSUME_SUCCESS;
}

// 根据最后一个分隔符获取字符串值
string MsgListener::getTagsValue(const string& strTags, const string& delim)
{
    string strValue;
    string::size_type found = strTags.find_last_of(delim);
    if (string::npos == found)
    {
        strValue = "";
    }
    else
    {
        strValue = strTags.substr(found + 1);
    }
    return strValue;
}

// 判断表名是否在指定范围 存在true, 不存在false
bool MsgListener::checkTableName(const string& strTabName)
{
    // 表名转换为小写
    string strLowTabName = publicFuc::toLower(strTabName);
    // 判断表名是否在需要订阅的表名集合中
    vector<string>::iterator it = find(vecSubscirbeTab.begin(), vecSubscirbeTab.end(), strLowTabName);
    if (it != vecSubscirbeTab.end())
    {
        return true;
    }

    return false;
}

// 检查消息是否合法
bool MsgListener::checkMqMessage(const MQMessageExt &msg)
{
    // 获取MQ消息中tags值
    string strTags = msg.getTags();
    string strMsgId = msg.getMsgId();

    // 获取tags值中表名，为空则跳过
    // tags 目前格式示例： "sghldev2/192.168.1.12:3306|-1|uhome.tablename"
    string strValue = getTagsValue(strTags, "|");
    if( strValue.length() > 0)
    {
        strValue = getTagsValue(strValue, ".");
        if( strValue.length() == 0)
        {
            // 休眠，避免CPU占用率过高
            usleep(2000);
            LOG_WARN("drop msg, msgId [%s] 1", strMsgId.c_str());
            return false;
        }
    }
    else
    {
        // tags值为空,不处理
        usleep(2000);
        LOG_WARN("drop msg, msgId [%s] 2", strMsgId.c_str());
        return false;
    }

    // 判断表名是否在指定范围内,不在则跳过
    if( !checkTableName(strValue) && !SubscribeAuth::getInstance()->checkConfigArea(strValue))
    {
        LOG_WARN("drop msg,not need deal table[%s] msgId [%s] 3", strValue.c_str(), strMsgId.c_str());
        return false;
    }

    // 解析消息
    Entry entryMsg;
    entryMsg.ParseFromString(msg.getBody());

    // 判断EntryType是否为RowData,非该类型数据不进行处理
    if( entryMsg.entrytype() != protocol::ROWDATA)
    {
        LOG_WARN("drop msg, entrytype[] is invalid, msgId [%s] 4", entryMsg.entrytype(), strMsgId.c_str());
        return false;
    }

    // 判断报文头是否存在
    if(!entryMsg.has_header())
    {
        LOG_WARN("drop msg, no msg header, msgId [%s] 5", strMsgId.c_str());
        return false;
    }

    // 仅处理新增/删除/更新事件
    if( !(protocol::INSERT == entryMsg.header().eventtype() ||
        protocol::DELETE == entryMsg.header().eventtype() ||
        protocol::UPDATE == entryMsg.header().eventtype()) )
    {
        LOG_WARN("drop msg, eventtype[%d] is invalid, msgId [%s] 6", entryMsg.header().eventtype(), strMsgId.c_str());
        return false;
    }

    return true;
}

// 通过表名和事件类型获取命令宏
int MsgListener::getCommndID(const string& strTabName, int nEventType)
{
    int iCmdID = -1;
    if( 0 == strTabName.compare(TABLE_ORGAN)) // 组织机构表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = ORGAN_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = ORGAN_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = ORGAN_DEL;
        }
    }
    else if( 0 == strTabName.compare(TABLE_COMMUNITY)) // 项目信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = COMMUNITY_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = COMMUNITY_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = COMMUNITY_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_POSITION)) // 项目位置表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = POSITION_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = POSITION_UPD;
        }

        else if (nEventType == protocol::DELETE)
        {
            iCmdID = POSTTION_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_AREA)) // 项目区域表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = AREA_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = AREA_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = AREA_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_BUILD)) // 楼栋位置表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = BUILD_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = BUILD_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = BUILD_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_UNIT)) // 单元信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = UNIT_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = UNIT_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = UNIT_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_HOUSE)) // 房屋信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = HOUSE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = HOUSE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = HOUSE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_USER)) // 员工信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = USER_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = USER_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = USER_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_CUSTOMER)) // 客户信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = CUSTOMER_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = CUSTOMER_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = CUSTOMER_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_RELATION)) // 客户和房屋关系表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = RELATION_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = RELATION_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = RELATION_DEL;
        }
    }
    else if( 0 == strTabName.compare(TABLE_CARPARK))  // 车场信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = CARPARK_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = CARPARK_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = CARPARK_DEL;
        }
    }
    else if( 0 == strTabName.compare(TABLE_EQUIPMENT)) // 设备设施表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_ORGCOMREL)) // 项目和组织机构关联表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = ORGCOM_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = ORGCOM_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = ORGCOM_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_CUSTAREA)) // 自定义区域表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = CUSTAREA_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = CUSTAREA_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = CUSTAREA_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_CARPLACE)) // 车位信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = CARPLACE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = CARPLACE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = CARPLACE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_CUSTCAR_REL)) // 客户房屋车位关系表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = CUSTCAR_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = CUSTCAR_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = CUSTCAR_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_JOBTITLE)) // 职位信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = JOBTITLE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = JOBTITLE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = JOBTITLE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_APPUSER)) // 用户信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = APPUSER_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = APPUSER_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = APPUSER_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PARKING_EQUIP)) // 道闸信息表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_EQUIP_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_EQUIP_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_EQUIP_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PARKING_EQUIP_AUTH)) // 车场设备授权
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_EQUIP_AUTH_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_EQUIP_AUTH_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_EQUIP_AUTH_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PARKING_CARD_REL)) // 业主停车卡关系
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_CARD_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_CARD_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_CARD_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PARKING_CARD_DEF)) // 月卡定义信息
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_CARD_DEF_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_CARD_DEF_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_CARD_DEF_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_TYPE)) // 设备类型信息
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_TYPE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_TYPE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_TYPE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_ATTR)) // 设备属性
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_ATTR_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_ATTR_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_ATTR_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_ATTR_VAL)) // 设备属性值
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_ATTR_VAL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_ATTR_VAL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_ATTR_VAL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_INST)) // 设备实例信息
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_INST_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_INST_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_INST_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_INST_ATTR)) // 设备实例属性
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_INST_ATTR_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_INST_ATTR_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_INST_ATTR_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_INST_REL)) // 设备实例关系信息
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_INST_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_INST_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_INST_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_DOOR)) // 门禁
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = DOOR_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = DOOR_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = DOOR_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_DOOR_AUTH)) // 门禁授权
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = DOOR_AUTH_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = DOOR_AUTH_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = DOOR_AUTH_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_USERAREA_REL)) // 管家与区域关系
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = USERAREA_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = USERAREA_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = USERAREA_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_CAR_INF)) // 车辆信息
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = CAR_INF_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = CAR_INF_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = CAR_INF_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_CUST_LIFT_REL)) // 客户与电梯门禁关系
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = CUST_LIFT_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = CUST_LIFT_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = CUST_LIFT_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EMP_LIFT_REL)) // 员工与电梯关系
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EMP_LIFT_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EMP_LIFT_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EMP_LIFT_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EMP_DOOR_REL)) // 员工与门禁关系
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EMP_DOOR_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EMP_DOOR_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EMP_DOOR_REL_UPD;
        }
    }
    else if (0 == strTabName.compare(TABLE_PLACE_AREA)) // 车场区域
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PLACE_AREA_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PLACE_AREA_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PLACE_AREA_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PRAKING_LANE)) // 车道
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_LANE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_LANE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_LANE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PARKING_DOOR)) // 出入口
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_DOOR_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_DOOR_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_DOOR_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_ATTR_VAL_REL)) // 设备属性与属性值关系表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_ATTR_VAL_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_ATTR_VAL_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_ATTR_VAL_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_ATTR_REL)) // 设备与属性关系表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_ATTR_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_ATTR_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_ATTR_REL_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PARKING_CARD)) // 停车卡
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_CARD_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_CARD_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_CARD_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PARKING_CARD_TYPE_AUTH)) // 车场卡类型授权表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_CARD_TYPE_AUTH_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_CARD_TYPE_AUTH_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_CARD_TYPE_AUTH_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PARKING_SENTRY)) // 岗亭信息
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PARKING_SENTRY_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PARKING_SENTRY_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PARKING_SENTRY_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_TEMPLATE_ATTR)) // 设备数据采集明细属性
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_TEMPLATE_ATTR_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_TEMPLATE_ATTR_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_TEMPLATE_ATTR_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_EQUIP_THRESHOLD_ATTR)) // 设备阀值采集明细属性
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIP_THRESHOLD_ATTR_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIP_THRESHOLD_ATTR_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIP_THRESHOLD_ATTR_DEL;
        }
    }
	else if (0 == strTabName.compare(TABLE_CARD_TYPE_PARKING_REL)) // 设备阀值采集明细属性
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = CARD_TYPE_PARKING_TYPE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = CARD_TYPE_PARKING_TYPE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = CARD_TYPE_PARKING_TYPE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_FLOOR)) // 楼层表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = FLOOR_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = FLOOR_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = FLOOR_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_RES_LEASE)) // 租赁逻辑资源表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = RES_LEASE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = RES_LEASE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = RES_LEASE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_ACCT_ITEM_TYPE)) // 账目类型表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = ACCT_ITEM_TYPE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = ACCT_ITEM_TYPE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = ACCT_ITEM_TYPE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_FEE_GROUP_TYPE)) // 费用科目组表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = FEE_GROUP_TYPE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = FEE_GROUP_TYPE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = FEE_GROUP_TYPE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_FEE_ITEM_TYPE)) // 费用科目表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = FEE_ITEM_TYPE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = FEE_ITEM_TYPE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = FEE_ITEM_TYPE_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_BILL_ACCT_FEE_ITEM)) // 账目类型与费用科目关系表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = BILL_ACCT_FEE_ITEM_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = BILL_ACCT_FEE_ITEM_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = BILL_ACCT_FEE_ITEM_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_REGION)) // 省市区字典表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = REGION_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = REGION_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = REGION_DEL;
        }
    }
    else if (0 == strTabName.compare(TABLE_PERSON_BLACK_WHITE)) // 黑白名单
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PERSON_BLACK_WHITE_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PERSON_BLACK_WHITE_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PERSON_BLACK_WHITE_DEL;
        }
    }
	else if (0 == strTabName.compare(TABLE_BLANK)) //土地
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = BLANK_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = BLANK_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = BLANK_DEL;
        }
    }
	else if (0 == strTabName.compare(TABLE_PUBAREA)) //公共区域
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = PUBAREA_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = PUBAREA_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = PUBAREA_DEL;
        }
    }
	else if (0 == strTabName.compare(TABLE_FIELD)) //场地资源
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = FIELD_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = FIELD_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = FIELD_DEL;
        }
    }
	else if (0 == strTabName.compare(TABLE_BILLBOARD)) //广告位资源
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = BILLBOARD_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = BILLBOARD_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = BILLBOARD_DEL;
        }
    }
	else if (0 == strTabName.compare(TABLE_DOOR_ADMINUSER_ACCESS)) // 员工门禁授权表
	{
		if (nEventType == protocol::INSERT)
		{
			iCmdID = DOOR_ADMINUSER_ACCESS_ADD;
		}
		else if (nEventType == protocol::UPDATE)
		{
			iCmdID = DOOR_ADMINUSER_ACCESS_UPD;
		}
		else if (nEventType == protocol::DELETE)
		{
			iCmdID = DOOR_ADMINUSER_ACCESS_DEL;
		}
	}
	else if (0 == strTabName.compare(TABLE_DOOR_USER_ACCESS_FULL)) // 客户门禁授权全量表
	{
		if (nEventType == protocol::INSERT)
		{
			iCmdID = DOOR_USER_ACCESS_FULL_ADD;
		}
		else if (nEventType == protocol::UPDATE)
		{
			iCmdID = DOOR_USER_ACCESS_FULL_UPD;
		}
		else if (nEventType == protocol::DELETE)
		{
			iCmdID = DOOR_USER_ACCESS_FULL_DEL;
		}
	}
	else if (0 == strTabName.compare(TABLE_CUST_VISIT_LOG)) // 客户门禁授权全量表
	{
		if (nEventType == protocol::INSERT)
		{
			iCmdID = CUST_VISIT_LOG_ADD;
		}
		else if (nEventType == protocol::UPDATE)
		{
			iCmdID = CUST_VISIT_LOG_UPD;
		}
		else if (nEventType == protocol::DELETE)
		{
			iCmdID = CUST_VISIT_LOG_DEL;
		}
	}
	else if (0 == strTabName.compare(TABLE_POST)) //岗位信息
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = POST_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = POST_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = POST_DEL;
        }
    }
	else if (0 == strTabName.compare(TABLE_USER_POST_REL)) //人员与岗位关系
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = USER_POST_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID =USER_POST_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = USER_POST_REL_DEL;
        }
    }	
	else if (0 == strTabName.compare(TABLE_EQUIPMENT_ATTR_ORGAN_REL)) //75-设备属性与组织机构关系表
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIPMENT_ATTR_ORGAN_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIPMENT_ATTR_ORGAN_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIPMENT_ATTR_ORGAN_REL_DEL;
        }
    }
	else if (0 == strTabName.compare(TABLE_EQUIPMENT_ORGAN_REL)) //76-设备类型与组织机构关系
    {
        if (nEventType == protocol::INSERT)
        {
            iCmdID = EQUIPMENT_ORGAN_REL_ADD;
        }
        else if (nEventType == protocol::UPDATE)
        {
            iCmdID = EQUIPMENT_ORGAN_REL_UPD;
        }
        else if (nEventType == protocol::DELETE)
        {
            iCmdID = EQUIPMENT_ORGAN_REL_DEL;
        }
    }		
    else if (0 == strTabName.compare(TABLE_MAIN_SUBSCRIBE) || 0 == strTabName.compare(TABLE_MAIN_DRIVE_SYSTEM))
    {
        iCmdID = FLUSH_SUBSCRIBE_AUTH;
    }

    return iCmdID;
}

