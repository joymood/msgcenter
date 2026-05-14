/********************************************
 **  模块名称：MqMsgSend.cpp
 **  模块功能:
 **  模块简述: 发送消息到RocketMQ消息类
 **  编 写 人: lzw978
 **  日    期: 2017.07.25
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/

#include "MqMsgSend.h"
#include "readersWriterData.h"
#include "servicedb.h"
#include "publicfuc.h"
#include "SubscribeAuth.h"
#include "msgPreserver.h"
#include "CBase64.h"
#include "publicIt.h"
#include "float_fix_writer.h"

extern char g_platformIdentifier[128];

//头部公共字段
static void objectCommAddMember(Value &object, Document::AllocatorType& allocator)
{
	//平台标识符
	object.AddMember("platformIdentifier", g_platformIdentifier, allocator);
}

//根据捕捉异常消息描述判断topic是否存在,如果mq客户端第三方库，异常描述信息有变动就需要跟着变动
static bool isNoRouteInfoOfTopic(const string &errType, string errMsg)
{
	std::transform(errMsg.begin(), errMsg.end(), errMsg.begin(), ::tolower);

	//异常描述信息
	static string subStr = "no route info of this topic";
	
	std::size_t found = errMsg.find(subStr);
	if (found != std::string::npos)
	{
		return true;
	}

	//异常类型
	static string typeStr = "MQClientException";
	if(0 == errType.compare(typeStr))
	{
		//异常描述信息
		static string subStr1 = "response is null";
		
		std::size_t found1 = errMsg.find(subStr1);
		if (found1 != std::string::npos)
		{
			return true;
		}
	}
	
	return false;	
}

SendMsgToMq::SendMsgToMq(const string& strNameServer, const string& strGroup, const string& strSendInstance, const bool saveMsgSwitch,const bool bEnableSelect, const std::string logTopic) :
    m_selector(NULL),m_producer(NULL), m_sendNmService(strNameServer), m_sendInstance(strSendInstance), m_sendGroup(strGroup), m_saveMsgSwitch(saveMsgSwitch),m_bEnableSelect(bEnableSelect),m_logTopic(logTopic)
{
}

SendMsgToMq::~SendMsgToMq()
{
	destory();
}

void SendMsgToMq::destory()
{
    if (NULL != m_producer)
    {
    	m_producer->shutdown();
        delete m_producer;
        m_producer = NULL;
    }

	if (NULL != m_selector)
	{
		delete m_selector;
		m_selector = NULL;
	}
}
int SendMsgToMq::init()
{
    try
    {
    	//消息队列选择器
    	m_selector = new IdMessageQueueSelector();
				
        // 定义生产者
        m_producer = new DefaultMQProducer(m_sendGroup);
        // 设置namesever
        m_producer->setNamesrvAddr(m_sendNmService);
        // 设置实例名
        m_producer->setInstanceName(m_sendInstance);
        // 启动服务
        m_producer->start();
    }
    catch (...)
    {
        LOG_ERROR("RocketMQ producer init error!");
        return SYS_ERR_FAILED;
    }
    return SYS_ERR_SUCCESS;
}

// 发送Json报文到MQ
int SendMsgToMq::SendJsonMsgToMq(const string& strBaseCode, const string& strDataArea, long msgOrganId, const string& strJsonMsg)
{
    LOG_INFO("SendJsonMsgToMq begin");
    // 构建相应的topic
    string strTopicName = TOPIC_FRONT + strBaseCode;
    // 发送到MQ对应的topic中
    try
    {
        // 构建MQ信息
        MQMessage msg(strTopicName,               // Topic
                    strDataArea,        // Tags
                    strJsonMsg         // MsgBody
        );

        if (!m_saveMsgSwitch)
        {
            //异步发送消息
            SampleSendCallback* pSendCallback = new SampleSendCallback();
            if(m_bEnableSelect)
            {
                //相同organId的数据放在同一队列
                m_producer->send(msg, m_selector, (void *)&msgOrganId, pSendCallback);
            }
            else
            {
                m_producer->send(msg, pSendCallback);
            }
        }
        else
        {
            // 同步发送消息
            SendResult sendResult;
            if(m_bEnableSelect)
            {
                //相同organId的数据放在同一队列
                sendResult = m_producer->send(msg, m_selector, (void *)&msgOrganId);
            }
            else
            {
                sendResult = m_producer->send(msg);
            }

            if (SendStatus::SEND_OK == sendResult.getSendStatus())
            {
                // 发送日志到mq（之前为通过ice调用写入日志），失败不做处理
                SendMsgLogToMq(sendResult.getMsgId(), strBaseCode, strDataArea, msgOrganId, strJsonMsg);
            }
            else
            {
                LOG_ERROR("Send MQ Msg fail. status=[%d]", sendResult.getSendStatus());
                return SYS_MC_SEND_FAILED;
            }
        }

        LOG_INFO("Send MQ: topic=[%s] jsonmsg=[%s]", strBaseCode.c_str(), strJsonMsg.c_str());
    }
    catch (MQClientException& e)
    {
        LOG_ERROR("Send MQ Msg exception. errorMsg = [%s] errorType = [%s] error = [%d]", e.what(), e.GetType(), e.GetError());
        if(isNoRouteInfoOfTopic(e.GetType(),e.what()))
        {
            //当作消费成功处理，处理下一个topic
            return SYS_ERR_SUCCESS;
        }

        return SYS_MC_SEND_FAILED;
    }
    catch (MQException& e)
    {
        LOG_ERROR("Send MQ Msg exception. errorMsg = [%s] errorType = [%s] error = [%d]", e.what(), e.GetType(), e.GetError());
        if(isNoRouteInfoOfTopic(e.GetType(),e.what()))
        {
            //当作消费成功处理，处理下一个topic
            return SYS_ERR_SUCCESS;
        }

        return SYS_MC_SEND_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("Send MQ Msg unknown exception!");
        return SYS_MC_SEND_FAILED;
    }

    LOG_INFO("SendJsonMsgToMq end");
    return SYS_ERR_SUCCESS;
}

// 发送json日志到mq
int SendMsgToMq::SendMsgLogToMq(const string& msgId, const string& baseCode, const string& tag, long msgOrganId, const string& msgBody)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value insert(kObjectType);
    insert.AddMember("msgId", msgId.c_str(), allocator);
    insert.AddMember("baseCode", baseCode.c_str(), allocator);
    insert.AddMember("tag", tag.c_str(), allocator);
    // 改了源码，传数字类型都会被转成字符串
    Value vMsgOrganId(msgOrganId);
    insert.AddMember("msgOrganId", vMsgOrganId, allocator);
    insert.AddMember("msgBody", msgBody.c_str(), allocator);
    Value vCreateTime(0);
    insert.AddMember("createTime", vCreateTime, allocator);

    // 添加根节点
    Value vVersion(1);
    root.AddMember("version", vVersion, allocator);
    Value vOpType(1);
    root.AddMember("opType", vOpType, allocator);
    root.AddMember("insert", insert, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    std::string retJsonMsg = buffer.GetString();

    // LOG_DEBUG("logJson = %s", retJsonMsg.c_str());
    try
    {
        // 构建MQ信息
        MQMessage msg(m_logTopic,           // Topic
                      "main_data_message",  // Tags
                      retJsonMsg            // MsgBody
        );

        SendResult sendResult = m_producer->send(msg);

        if (SendStatus::SEND_OK != sendResult.getSendStatus())
        {
            LOG_ERROR("save message fail");
        }

    }
    catch (MQClientException& e)
    {
        LOG_ERROR("Send MQ Msg exception. errorMsg = [%s] error = [%d]", e.what(), e.GetError());
        return SYS_MC_SEND_FAILED;
    }
    catch (MQException& e)
    {
        LOG_ERROR("Send MQ Msg exception. errorMsg = [%s] error = [%d]", e.what(), e.GetError());
        return SYS_MC_SEND_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("Send MQ Msg unknown exception!");
        return SYS_MC_SEND_FAILED;
    }
    return SYS_ERR_SUCCESS;
}


// 业务处理
int SendMsgToMq::Do_MqMsg_Send(Msg *pMsg,const string& baseCode)
{
    int iRet = 0;
    int nCmdID         = pMsg->getCmdID();
    string strDataArea = pMsg->getDataArea();
    string strChgType  = pMsg->getChgType();
    string strKeyId    = pMsg->getKeyId();
    vector<string> basecodeList;

    if (!baseCode.empty())
    {
        basecodeList.push_back(baseCode);
    }
    else
    {
        if (!SubscribeAuth::getInstance()->getBaseCodeList(pMsg,strDataArea, basecodeList) || basecodeList.size() == 0)
        {
            LOG_ERROR("get basecode list failed, droped data, dataarea[%s]", strDataArea.c_str());
            return SYS_MC_DATA_DROPED;
        }
    }

    for(vector<string>::iterator it = basecodeList.begin(); it != basecodeList.end(); ++it)
    {
        // 根节点赋值
        stuRetMsgRoot sRetMsgRoot;
        sRetMsgRoot.strBaseCode   = *it;
        sRetMsgRoot.strChangeType = strChgType;
        sRetMsgRoot.strDataArea   = strDataArea;
        sRetMsgRoot.strChangeID   = strKeyId;
		sRetMsgRoot.iMsgOrganId   = 0;
		
        LOG_DEBUG("start to deal cmdid=[%d], baseCode=[%s]", nCmdID, it->c_str());
        
        // 获取变更数据列表
        switch (nCmdID)
        {
        // 组织机构
        case ORGAN_ADD:
        case ORGAN_DEL:
        case ORGAN_UPD:
            iRet = Do_Organ_Send(pMsg, sRetMsgRoot);
            break;
        // 项目信息
        case COMMUNITY_ADD:
        case COMMUNITY_DEL:
        case COMMUNITY_UPD:
            iRet = Do_Community_Send(pMsg, sRetMsgRoot);
            break;
        // 项目位置
        case POSITION_ADD:
        case POSTTION_DEL:
        case POSITION_UPD:
            iRet = Do_Position_Send(pMsg, sRetMsgRoot);
            break;
        // 项目区域
        case AREA_ADD:
        case AREA_DEL:
        case AREA_UPD:
            iRet = Do_Area_Send(pMsg, sRetMsgRoot);
            break;
        // 楼栋信息
        case BUILD_ADD:
        case BUILD_DEL:
        case BUILD_UPD:
            iRet = Do_Build_Send(pMsg, sRetMsgRoot);
            break;
        // 单元信息
        case UNIT_ADD:
        case UNIT_DEL:
        case UNIT_UPD:
            iRet = Do_Unit_Send(pMsg, sRetMsgRoot);
            break;
        // 房屋信息
        case HOUSE_ADD:
        case HOUSE_DEL:
        case HOUSE_UPD:
            iRet = Do_House_Send(pMsg, sRetMsgRoot);
            break;
        // 用户信息
        case USER_ADD:
        case USER_DEL:
        case USER_UPD:
            iRet = Do_User_Send(pMsg, sRetMsgRoot);
            break;
        // 客户信息
        case CUSTOMER_ADD:
        case CUSTOMER_DEL:
        case CUSTOMER_UPD:
            iRet = Do_Customer_Send(pMsg, sRetMsgRoot);
            break;
        // 客户房屋关系信息
        case RELATION_ADD:
        case RELATION_DEL:
        case RELATION_UPD:
            iRet = Do_Relation_Send(pMsg, sRetMsgRoot);
            break;
        // 车场信息
        case CARPARK_ADD:
        case CARPARK_DEL:
        case CARPARK_UPD:
            iRet = Do_CarParking_Send(pMsg, sRetMsgRoot);
            break;
        // 设备设施信息
        case EQUIP_ADD:
        case EQUIP_DEL:
        case EQUIP_UPD:
            iRet = Do_Equipment_Send(pMsg, sRetMsgRoot);
            break;
        // 组织机构和项目关系信息
        case ORGCOM_REL_ADD:
        case ORGCOM_REL_UPD:
        case ORGCOM_REL_DEL:
            iRet = Do_OrgComRel_Send(pMsg, sRetMsgRoot);
            break;
        // 自定义区域信息
        case CUSTAREA_ADD:
        case CUSTAREA_UPD:
        case CUSTAREA_DEL:
            iRet = Do_CustAreaRel_Send(pMsg, sRetMsgRoot);
            break;
        // 车位信息
        case CARPLACE_ADD:
        case CARPLACE_UPD:
        case CARPLACE_DEL:
            iRet = Do_CarPlace_Send(pMsg, sRetMsgRoot);
            break;
        // 客户房屋车位关系
        case CUSTCAR_REL_ADD:
        case CUSTCAR_REL_UPD:
        case CUSTCAR_REL_DEL:
            iRet = Do_CustCarRel_Send(pMsg, sRetMsgRoot);
            break;
        // 职位信息表
        case JOBTITLE_ADD:
        case JOBTITLE_UPD:
        case JOBTITLE_DEL:
            iRet = Do_JobTitle_Send(pMsg, sRetMsgRoot);
            break;

        // 用户信息
        case APPUSER_ADD:
        case APPUSER_UPD:
        case APPUSER_DEL:
            break;
        // 道闸信息
        case   PARKING_EQUIP_ADD:
        case   PARKING_EQUIP_UPD:
        case   PARKING_EQUIP_DEL:
            iRet = Do_ParkingEquip_Send(pMsg, sRetMsgRoot);
            break;
        // 道闸与月卡授权
        case   PARKING_EQUIP_AUTH_ADD:
        case   PARKING_EQUIP_AUTH_UPD:
        case   PARKING_EQUIP_AUTH_DEL:
            iRet = Do_ParkingEquipAuth_Send(pMsg, sRetMsgRoot);
            break;
        // 业主停车卡关系
        case   PARKING_CARD_REL_ADD:
        case   PARKING_CARD_REL_UPD:
        case   PARKING_CARD_REL_DEL:
            iRet = Do_BillOwnerParkingCardRel_Send(pMsg, sRetMsgRoot);
            break;
        // 月卡定义信息
        case   PARKING_CARD_DEF_ADD:
        case   PARKING_CARD_DEF_UPD:
        case   PARKING_CARD_DEF_DEL:
            iRet = Do_BillParkingCardDef_Send(pMsg, sRetMsgRoot);
            break;
        // 设备类型信息
        case   EQUIP_TYPE_ADD:
        case   EQUIP_TYPE_UPD:
        case   EQUIP_TYPE_DEL:
            iRet = Do_TbUhomeEquipment_Send(pMsg, sRetMsgRoot);
            break;
        // 设备属性
        case   EQUIP_ATTR_ADD:
        case   EQUIP_ATTR_UPD:
        case   EQUIP_ATTR_DEL:
            iRet = Do_TbUhomeEquipmentAttr_Send(pMsg, sRetMsgRoot);
            break;
        // 设备属性值
        case   EQUIP_ATTR_VAL_ADD:
        case   EQUIP_ATTR_VAL_UPD:
        case   EQUIP_ATTR_VAL_DEL:
            iRet = Do_TbUhomeEquipmentAttrVal_Send(pMsg, sRetMsgRoot);
            break;
        // 设备实例信息
        case   EQUIP_INST_ADD:
        case   EQUIP_INST_UPD:
        case   EQUIP_INST_DEL:
            iRet = Do_TbUhomeEquipmentInst_Send(pMsg, sRetMsgRoot);
            break;
        // 设备实例属性
        case   EQUIP_INST_ATTR_ADD:
        case   EQUIP_INST_ATTR_UPD:
        case   EQUIP_INST_ATTR_DEL:
            iRet = Do_TbUhomeEquipmentInstAttr_Send(pMsg, sRetMsgRoot);
            break;
        // 设备实例关系信息
        case   EQUIP_INST_REL_ADD:
        case   EQUIP_INST_REL_UPD:
        case   EQUIP_INST_REL_DEL:
            iRet = Do_EquipmentInstRel_Send(pMsg, sRetMsgRoot);
            break;
        // 门禁
        case   DOOR_ADD:
        case   DOOR_UPD:
        case   DOOR_DEL:
            iRet = Do_TbUhomeDoor_Send(pMsg, sRetMsgRoot);
            break;
        // 门禁授权
        case   DOOR_AUTH_ADD:
        case   DOOR_AUTH_UPD:
        case   DOOR_AUTH_DEL:
            iRet = Do_TbUhomeUserAccess_Send(pMsg, sRetMsgRoot);
            break;
        // 管家与区域关系
        case   USERAREA_REL_ADD:
        case   USERAREA_REL_UPD:
        case   USERAREA_REL_DEL:
            iRet = Do_TbUhomeUserAreaRel_Send(pMsg, sRetMsgRoot);
            break;
        // 车辆信息
        case   CAR_INF_ADD:
        case   CAR_INF_UPD:
        case   CAR_INF_DEL:
            iRet = Do_TbUhomeCarInfo_Send(pMsg, sRetMsgRoot);
            break;
        // 客户与电梯门禁关系
        case   CUST_LIFT_REL_ADD:
        case   CUST_LIFT_REL_UPD:
        case   CUST_LIFT_REL_DEL:
            break;
        // 员工与电梯关系
        case   EMP_LIFT_REL_ADD:
        case   EMP_LIFT_REL_UPD:
        case   EMP_LIFT_REL_DEL:
            break;
        // 员工与门禁关系
        case   EMP_DOOR_REL_ADD:
        case   EMP_DOOR_REL_UPD:
        case   EMP_DOOR_REL_DEL:
            break;
        // 车场区域
        case   PLACE_AREA_ADD:
        case   PLACE_AREA_UPD:
        case   PLACE_AREA_DEL:
            iRet = Do_TbUhomePlaceArea_Send(pMsg, sRetMsgRoot);
            break;
        // 车道
        case   PARKING_LANE_ADD:
        case   PARKING_LANE_UPD:
        case   PARKING_LANE_DEL:
            iRet = Do_ParkingLane_Send(pMsg, sRetMsgRoot);
            break;
        // 出入口
        case   PARKING_DOOR_ADD:
        case   PARKING_DOOR_UPD:
        case   PARKING_DOOR_DEL:
            iRet = Do_ParkingDoor_Send(pMsg, sRetMsgRoot);
            break;
        // 设备属性与属性值关系
        case   EQUIP_ATTR_VAL_REL_ADD:
        case   EQUIP_ATTR_VAL_REL_UPD:
        case   EQUIP_ATTR_VAL_REL_DEL:
            iRet = Do_TbUhomeEquipAttrValRel_Send(pMsg, sRetMsgRoot);
            break;
        // 设备与属性关系
        case   EQUIP_ATTR_REL_ADD:
        case   EQUIP_ATTR_REL_UPD:
        case   EQUIP_ATTR_REL_DEL:
            iRet = Do_TbUhomeEquipAttrRel_Send(pMsg, sRetMsgRoot);
            break;
        // 停车卡
        case   PARKING_CARD_ADD:
        case   PARKING_CARD_UPD:
        case   PARKING_CARD_DEL:
            iRet = Do_BillParkingCard_Send(pMsg, sRetMsgRoot);
            break;
        // 卡类型授权
        case   PARKING_CARD_TYPE_AUTH_ADD:
        case   PARKING_CARD_TYPE_AUTH_UPD:
        case   PARKING_CARD_TYPE_AUTH_DEL:
            iRet = Do_ParkingCardTypeAuth_Send(pMsg, sRetMsgRoot);
            break;
        // 岗亭信息
        case   PARKING_SENTRY_ADD:
        case   PARKING_SENTRY_UPD:
        case   PARKING_SENTRY_DEL:
            iRet = Do_ParkingSentry_Send(pMsg, sRetMsgRoot);
            break;
        // 设备数据明细采集属性
        case   EQUIP_TEMPLATE_ATTR_ADD:
        case   EQUIP_TEMPLATE_ATTR_UPD:
        case   EQUIP_TEMPLATE_ATTR_DEL:
            iRet = Do_EquipTemplateAttr_Send(pMsg, sRetMsgRoot);
            break;
        // 设备阀值采集属性
        case   EQUIP_THRESHOLD_ATTR_ADD:
        case   EQUIP_THRESHOLD_ATTR_UPD:
        case   EQUIP_THRESHOLD_ATTR_DEL:
            iRet = Do_EquipThresholdAttr_Send(pMsg, sRetMsgRoot);
            break;
		// 月卡类型车位关系
		case CARD_TYPE_PARKING_TYPE_ADD:
		case CARD_TYPE_PARKING_TYPE_UPD:
		case CARD_TYPE_PARKING_TYPE_DEL:
			iRet = Do_CardTypeParkingRel_Send(pMsg, sRetMsgRoot);
			break;
        // 楼层表
		case FLOOR_ADD:
		case FLOOR_UPD:
		case FLOOR_DEL:
			iRet = Do_TbUhomeFloor_Send(pMsg, sRetMsgRoot);
			break;
        // 租赁逻辑资源表
		case RES_LEASE_ADD:
		case RES_LEASE_UPD:
		case RES_LEASE_DEL:
			iRet = Do_ResLease_Send(pMsg, sRetMsgRoot);
			break;
        
        //项目组织机构关系--新增项目位置
        case ORGCOMREL_ADD_POSITION:
            iRet = Do_OrgComRel_Position_Send(pMsg, sRetMsgRoot);
            break;
        
        // 账目类型
		case ACCT_ITEM_TYPE_ADD:
		case ACCT_ITEM_TYPE_UPD:
		case ACCT_ITEM_TYPE_DEL:
			iRet = Do_AcctItemType_Send(pMsg, sRetMsgRoot);
            break;
        // 费用科目组表
		case FEE_GROUP_TYPE_ADD:
		case FEE_GROUP_TYPE_UPD:
		case FEE_GROUP_TYPE_DEL:
			iRet = Do_FeeGroupType_Send(pMsg, sRetMsgRoot);
            break;
        // 账目类型
		case FEE_ITEM_TYPE_ADD:
		case FEE_ITEM_TYPE_UPD:
		case FEE_ITEM_TYPE_DEL:
			iRet = Do_FeeItemType_Send(pMsg, sRetMsgRoot);
            break;
        // 账目类型
		case BILL_ACCT_FEE_ITEM_ADD:
		case BILL_ACCT_FEE_ITEM_UPD:
		case BILL_ACCT_FEE_ITEM_DEL:
			iRet = Do_BillAcctFeeItem_Send(pMsg, sRetMsgRoot);
            break;
        // 省市区字典表
		case REGION_ADD:
		case REGION_UPD:
		case REGION_DEL:
			iRet = Do_TbUhomeRegion_Send(pMsg, sRetMsgRoot);
            break;
        // 黑白名单
		case PERSON_BLACK_WHITE_ADD:
		case PERSON_BLACK_WHITE_UPD:
		case PERSON_BLACK_WHITE_DEL:
			iRet = Do_PersonBlackWhite_Send(pMsg, sRetMsgRoot);
            break;
        // 土地
		case BLANK_ADD:
		case BLANK_UPD:
		case BLANK_DEL:
			iRet = Do_Blank_Send(pMsg, sRetMsgRoot);
            break;
		// 公共区域
		case PUBAREA_ADD:
		case PUBAREA_UPD:
		case PUBAREA_DEL:
			iRet = Do_PubArea_Send(pMsg, sRetMsgRoot);
            break;
		// 场地资源
		case FIELD_ADD:
		case FIELD_UPD:
		case FIELD_DEL:
			iRet = Do_Field_Send(pMsg, sRetMsgRoot);
            break;
        // 广告位资源
		case BILLBOARD_ADD:
		case BILLBOARD_UPD:
		case BILLBOARD_DEL:
			iRet = Do_Billboard_Send(pMsg, sRetMsgRoot);
            break;
		case DOOR_ADMINUSER_ACCESS_ADD:
		case DOOR_ADMINUSER_ACCESS_UPD:
		case DOOR_ADMINUSER_ACCESS_DEL:
			iRet = Do_Door_Admin_User_Access_Send(pMsg, sRetMsgRoot);
			break;
		case DOOR_USER_ACCESS_FULL_ADD:
		case DOOR_USER_ACCESS_FULL_UPD:
		case DOOR_USER_ACCESS_FULL_DEL:
			iRet = Do_Door_User_Access_Full_Send(pMsg, sRetMsgRoot);
			break;
		case CUST_VISIT_LOG_ADD:
		case CUST_VISIT_LOG_UPD:
		case CUST_VISIT_LOG_DEL:
			iRet = Do_Cust_Visit_Log_Send(pMsg, sRetMsgRoot);
			break;
		// 岗位信息
		case POST_ADD:
		case POST_UPD:
		case POST_DEL:
			iRet = Do_Post_Send(pMsg, sRetMsgRoot);
            break;
		// 人员与岗位关系
		case USER_POST_REL_ADD:
		case USER_POST_REL_UPD:
		case USER_POST_REL_DEL:
			iRet = Do_UserPostRel_Send(pMsg, sRetMsgRoot);
            break;
		// 设备属性与组织机构关系表
		case EQUIPMENT_ATTR_ORGAN_REL_ADD:
		case EQUIPMENT_ATTR_ORGAN_REL_UPD:
		case EQUIPMENT_ATTR_ORGAN_REL_DEL:
			iRet = Do_EquipmentAttrOrganRel_Send(pMsg, sRetMsgRoot);
			break;
		// 设备类型与组织机构关系
		case EQUIPMENT_ORGAN_REL_ADD:
		case EQUIPMENT_ORGAN_REL_UPD:
		case EQUIPMENT_ORGAN_REL_DEL:
			iRet = Do_EquipmentOrganRel_Send(pMsg, sRetMsgRoot);
			break;	
        default:
			LOG_WARN("unknow cmdid=[%d], drop data", nCmdID);
            iRet = SYS_MC_DATA_DROPED;
            break;
        }

        // 判断处理结果,仅记录日志
        if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
        {
            LOG_ERROR("cmdid=[%d]: baseCode=[%s] Do_MqMsg_Send deal error", nCmdID, it->c_str());
            break;
        }
    }
    
    return iRet;
}


// 组织机构映射(根据提供的映射关系做转换)
int SendMsgToMq::ChgOrgTypeMap(const int iOrgType, string &strOrgType)
{
    switch (iOrgType)
    {
    case 1:
        strOrgType = "02"; // 公司
        break;
    case 6:
        strOrgType = "10"; // 项目
        break;
    case 7:
        strOrgType = "06"; // 部门
        break;
    case 10:
        strOrgType = "05"; // 专业化公司
        break;
    case 16:
        strOrgType = "07"; // 管理中心
        break;
    case 17:
        strOrgType = "09"; // 办事处
        break;
    case 18:
        strOrgType = "08"; // 管理处
        break;
    case 20:
        strOrgType = "01"; // 集团
        break;
    case 21:
        strOrgType = "03"; // 分公司
        break;
    case 22:
        strOrgType = "04"; // 子公司
        break;
    default:
        char szOrgType[20] = { 0 };
        sprintf(szOrgType, "%d", iOrgType);
        strOrgType = szOrgType;
        break;
    }
    return SYS_ERR_SUCCESS;
}

// 转换四格内部房屋状态(定义表profession_type)到外部房屋状态(接口文档2.4房屋状态定义)
int SendMsgToMq::ChgHouseStatusMap(const int masterStatus, int &iHouseStatus)
{
    // masterStatus代表profession_type表中定义的枚举项, iHouseStatus表示为接口文档定义的房屋状态枚举值
    switch (masterStatus)
    {
    case 5010:
        iHouseStatus = 1010; // 待售
        break;
    case 5020:
        iHouseStatus = 1011; // 预售
        break;
    case 5030:
        iHouseStatus = 1012; // 已售
        break;
    case 5040:
        iHouseStatus = 1013; // 查封
        break;
    case 5050:
        iHouseStatus = 1014; // 抵押
        break;
    case 5060:
        iHouseStatus = 1015; // 空置
        break;
    case 5070:
        iHouseStatus = 2010; // 待入伙
        break;
    case 5080:
        iHouseStatus = 2011; // 入伙中
        break;
    case 5090:
        iHouseStatus = 2012; // 已入伙
        break;
    case 5100:
        iHouseStatus = 2013; // 待装修
        break;
    case 5110:
        iHouseStatus = 2014; // 装修中
        break;
    case 5120:
        iHouseStatus = 2015; // 已装修
        break;
    case 5130:
        iHouseStatus = 3010; // 在用
        break;
    case 5140:
        iHouseStatus = 4010; // 待出租
        break;
    case 5150:
        iHouseStatus = 4011; // 已预定
        break;
    case 5160:
        iHouseStatus = 4012; // 已保留
        break;
    case 5170:
        iHouseStatus = 4013; // 已出租
        break;
    case 5180:
        iHouseStatus = 4014; // 待放盘
        break;
    case 5190:
        iHouseStatus = 4015; // 装修中
        break;
    case 5200:
        iHouseStatus = 4016; // 到期未退场
        break;
    case 5210:
        iHouseStatus = 5010; // 待售
        break;
    case 5220:
        iHouseStatus = 5011; // 已售
        break;
    case 5230:
        iHouseStatus = 5012; // 查封
        break;
    case 5240:
        iHouseStatus = 5013; // 抵押
        break;
    case 5250:
        iHouseStatus = 5014; // 空置
        break;
    case 5260:
        iHouseStatus = 6010; // 注销
        break;
    default:
        iHouseStatus = masterStatus;
        break;
    }
    return SYS_ERR_SUCCESS;
}

// 转换四格内部房屋类型(定义表profession_type)到外部房屋类型(接口文档2.5房屋类型定义)
int SendMsgToMq::ChgHouseTypeMap(const int masterType, int &iHouseType)
{
    // masterStatus代表profession_type表中定义的枚举项, iHouseType表示为接口文档定义的房屋类型枚举值
    switch (masterType)
    {
    case 3010:
        iHouseType = 10; // 普通住宅
        break;
    case 3020:
        iHouseType = 11; // 别墅
        break;
    case 3030:
        iHouseType = 12; // 公寓
        break;
    case 3070:
        iHouseType = 13; // 商铺
        break;
        //会所类型,暂时使用“其它”类型代替
    case 3180:
        iHouseType = 14; // 会所
        break;
    case 3050:
        iHouseType = 15; // 宿舍
        break;
    case 3120:
        iHouseType = 16; // 厂房
        break;
    case 3110:
        iHouseType = 17; // 仓库
        break;
    case 3130:
        iHouseType = 18; // 教室
        break;
    case 2030:
        iHouseType = 19; // 写字楼
        break;
    case 3060:
        iHouseType = 20; // 办公
        break;
    default:
        iHouseType = masterType;
        break;
    }
    return SYS_ERR_SUCCESS;
}

// 获取虚拟组织机构id
int SendMsgToMq::GetVirtualOrganId(const long iCommunityId, long& iVirtualOrganId)
{
	int iRet = 0;
	
	iVirtualOrganId = 0;
	if(m_saveMsgSwitch && iCommunityId > 0)
	{
		servicedb sdb(DB_NUM0, false);
		iRet = sdb.QueryVirtualOrganId(iCommunityId,iVirtualOrganId); 
	}

	return iRet;
}

// 组织机构信息
int SendMsgToMq::Do_Organ_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更数据列表
    MsgOrgan *pMsgOrgan = (MsgOrgan *)pMsg;
    vecOrganList &vDataList = pMsgOrgan->getDataList();

    vecOrganList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackOrganJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].organ_id);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 项目信息: tb_uhome_community
int SendMsgToMq::Do_Community_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更数据列表
    MsgCommunity *pMsgTable = (MsgCommunity *)pMsg;
    vecTbUhomeCommList &vDataList = pMsgTable->getDataList();

    vecTbUhomeCommList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackCommunityJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].community_id);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 项目位置
int SendMsgToMq::Do_Position_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更数据列表
    MsgPosition *pMsgTable = (MsgPosition *)pMsg;
    vecTbUhomeCommPosiList &vDataList = pMsgTable->getDataList();

    vecTbUhomeCommPosiList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackPositionJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].position_id);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 项目区域信息
int SendMsgToMq::Do_Area_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgArea *pMsgTable = (MsgArea *)pMsg;
    vecTbUhomeAreaList &vDataList = pMsgTable->getDataList();

    vecTbUhomeAreaList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackAreaJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].area_id);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 楼栋信息
int SendMsgToMq::Do_Build_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更数据列表
    MsgBuild *pMsgTable = (MsgBuild *)pMsg;
    vecTbUhomeBuildList &vDataList = pMsgTable->getDataList();

    vecTbUhomeBuildList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackBuildJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].build_id);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 单元信息
int SendMsgToMq::Do_Unit_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更数据列表
    MsgUnit *pMsgTable = (MsgUnit *)pMsg;
    vecTbUhomeBuildUnitList &vDataList = pMsgTable->getDataList();

    vecTbUhomeBuildUnitList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackUnitJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].sid);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 房屋信息
int SendMsgToMq::Do_House_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更数据列表
    MsgHouse *pMsgTable = (MsgHouse *)pMsg;
    vecTbUhomeHouseList &vDataList = pMsgTable->getDataList();

    vecTbUhomeHouseList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackHouseJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].house_id);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 用户信息
int SendMsgToMq::Do_User_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgUser *pMsgTable = (MsgUser *)pMsg;
    vecTbUhomeAdminUserList &vDataList = pMsgTable->getDataList();

    vecTbUhomeAdminUserList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackUserJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].user_id);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 客户信息
int SendMsgToMq::Do_Customer_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgCustomer *pMsgTable = (MsgCustomer *)pMsg;
    vecCustomerList &vDataList = pMsgTable->getDataList();

    vecCustomerList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackCustomerJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].cust_id);
            //return iRet;
            continue;
        }

        // 发送到MQ对应的topic中
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 房屋客户关系信息
int SendMsgToMq::Do_Relation_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgRelation *pMsgTable = (MsgRelation *)pMsg;
    vecCustHouseList &vDataList = pMsgTable->getDataList();

    vecCustHouseList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackRelationJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].cust_house_rel_id);
            //return iRet;
            continue;
        }

        // 发送报文
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

//  车场信息
int SendMsgToMq::Do_CarParking_Send(Msg* pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgCarParking *pMsgTable = (MsgCarParking *)pMsg;
    vecParkingPlaceInfList &vDataList = pMsgTable->getDataList();

    vecParkingPlaceInfList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackCarParkJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].place_id);
            //return iRet;
            continue;
        }

        // 发送报文
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 设备设施信息
int SendMsgToMq::Do_Equipment_Send(Msg* pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgEquipment *pMsgTable = (MsgEquipment *)pMsg;
    vecEquipMentInfoList &vDataList = pMsgTable->getDataList();

    vecEquipMentInfoList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackEquipmentJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].equipment_id);
            //return iRet;
            continue;
        }

        // 发送报文
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 组织机构和项目关系信息 organ_com_rel
int SendMsgToMq::Do_OrgComRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgOrgComRel *pMsgTable = (MsgOrgComRel *)pMsg;
    vecOrganComRelList &vDataList = pMsgTable->getDataList();

    vecOrganComRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackOrgComRelMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].rel_id);
            //return iRet;
            continue;
        }

        // 发送报文
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 自定义区域信息
int SendMsgToMq::Do_CustAreaRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgCustAreaRel *pMsgTable = (MsgCustAreaRel *)pMsg;
    vecOrganAreaRelList &vDataList = pMsgTable->getDataList();

    vecOrganAreaRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackCustAreaRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty empty [%d]", tmpDataList[0].custom_area_id);
            //return iRet;
            continue;
        }

        // 发送报文
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 车位信息
int SendMsgToMq::Do_CarPlace_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgCarPlace *pMsgTable = (MsgCarPlace *)pMsg;
    vecParkingTabList &vDataList = pMsgTable->getDataList();

    vecParkingTabList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackCarPlaceJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].parking_id);
            //return iRet;
            continue;
        }

        // 发送报文
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 客户房屋车位关系信息
int SendMsgToMq::Do_CustCarRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgCustCarRel *pMsgTable = (MsgCustCarRel *)pMsg;
    vecCustCarRelList &vDataList = pMsgTable->getDataList();

    vecCustCarRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackCustCarRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].cust_house_parking_rel_id);
            //return iRet;
            continue;
        }

        // 发送报文
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

int SendMsgToMq::Do_JobTitle_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更列表
    MsgJobTitle *pMsgTable = (MsgJobTitle *)pMsg;
    vecJobTitleList &vDataList = pMsgTable->getDataList();

    vecJobTitleList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        // 组装json报文
        string strJsonMsg;
        int iRet = PackJobTitleJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].jobid);
            //return iRet;
            continue;
        }

        // 发送报文
        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// TODO用户信息
// 道闸信息
int SendMsgToMq::Do_ParkingEquip_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgParkingEquipment *pMsgTable = (MsgParkingEquipment *)pMsg;
    vecParkingEquipmentList &vDataList = pMsgTable->getDataList();

    vecParkingEquipmentList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackParkingEquipJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].parking_equip_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 道闸与月卡授权
int SendMsgToMq::Do_ParkingEquipAuth_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgParkingEquipAuth *pMsgTable = (MsgParkingEquipAuth *)pMsg;
    vecParkingEquipAuthList &vDataList = pMsgTable->getDataList();

    vecParkingEquipAuthList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackParkingEquipAuthJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equip_auth_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 业主停车卡关系
int SendMsgToMq::Do_BillOwnerParkingCardRel_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgBillOwnerParkingCardRel *pMsgTable = (MsgBillOwnerParkingCardRel *)pMsg;
    vecBillOwnerParkingCardRelList &vDataList = pMsgTable->getDataList();

    vecBillOwnerParkingCardRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackBillOwnerParkingCardRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].rel_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 月卡定义信息
int SendMsgToMq::Do_BillParkingCardDef_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgBillParkingCardDef *pMsgTable = (MsgBillParkingCardDef *)pMsg;
    vecBillParkingCardDefList &vDataList = pMsgTable->getDataList();

    vecBillParkingCardDefList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackBillParkingCardDefJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty empty [%ld]", tmpDataList[0].card_type_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 设备类型信息
int SendMsgToMq::Do_TbUhomeEquipment_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeEquipment *pMsgTable = (MsgTbUhomeEquipment *)pMsg;
    vecTbUhomeEquipmentList &vDataList = pMsgTable->getDataList();

    vecTbUhomeEquipmentList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeEquipmentJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equipment_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 设备属性
int SendMsgToMq::Do_TbUhomeEquipmentAttr_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeEquipmentAttr *pMsgTable = (MsgTbUhomeEquipmentAttr *)pMsg;
    vecTbUhomeEquipmentAttrList &vDataList = pMsgTable->getDataList();

    vecTbUhomeEquipmentAttrList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeEquipmentAttrJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equipment_attr_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 设备属性值
int SendMsgToMq::Do_TbUhomeEquipmentAttrVal_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeEquipmentAttrVal *pMsgTable = (MsgTbUhomeEquipmentAttrVal *)pMsg;
    vecTbUhomeEquipmentAttrValList &vDataList = pMsgTable->getDataList();

    vecTbUhomeEquipmentAttrValList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeEquipmentAttrValJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equipment_attr_val_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }
    
    return SYS_ERR_SUCCESS;
}
// 设备实例信息
int SendMsgToMq::Do_TbUhomeEquipmentInst_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeEquipmentInst *pMsgTable = (MsgTbUhomeEquipmentInst *)pMsg;
    vecTbUhomeEquipmentInstList &vDataList = pMsgTable->getDataList();

    vecTbUhomeEquipmentInstList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeEquipmentInstJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equipment_inst_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 设备实例属性
int SendMsgToMq::Do_TbUhomeEquipmentInstAttr_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeEquipmentInstAttr *pMsgTable = (MsgTbUhomeEquipmentInstAttr *)pMsg;
    vecTbUhomeEquipmentInstAttrList &vDataList = pMsgTable->getDataList();

    vecTbUhomeEquipmentInstAttrList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeEquipmentInstAttrJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equipment_inst_attr_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 设备实例关系信息
int SendMsgToMq::Do_EquipmentInstRel_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgEquipmentInstRel *pMsgTable = (MsgEquipmentInstRel *)pMsg;
    vecEquipmentInstRelList &vDataList = pMsgTable->getDataList();

    vecEquipmentInstRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackEquipmentInstRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equipment_inst_rel_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 门禁
int SendMsgToMq::Do_TbUhomeDoor_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeDoor *pMsgTable = (MsgTbUhomeDoor *)pMsg;
    vecTbUhomeDoorList &vDataList = pMsgTable->getDataList();

    vecTbUhomeDoorList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeDoorJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].door_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 门禁授权
int SendMsgToMq::Do_TbUhomeUserAccess_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeUserAccess *pMsgTable = (MsgTbUhomeUserAccess *)pMsg;
    vecTbUhomeUserAccessList &vDataList = pMsgTable->getDataList();

    vecTbUhomeUserAccessList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeUserAccessJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].access_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 管家与区域关系
int SendMsgToMq::Do_TbUhomeUserAreaRel_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeUserAreaRel *pMsgTable = (MsgTbUhomeUserAreaRel *)pMsg;
    vecTbUhomeUserAreaRelList &vDataList = pMsgTable->getDataList();

    vecTbUhomeUserAreaRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeUserAreaRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].rel_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}
// 车辆信息
int SendMsgToMq::Do_TbUhomeCarInfo_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeCarInfo *pMsgTable = (MsgTbUhomeCarInfo *)pMsg;
    vecTbUhomeCarInfoList &vDataList = pMsgTable->getDataList();

    vecTbUhomeCarInfoList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeCarInfoJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].car_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 客户与电梯门禁关系
// 员工与电梯关系
// 员工与门禁关系

// 车场区域
int SendMsgToMq::Do_TbUhomePlaceArea_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomePlaceArea *pMsgTable = (MsgTbUhomePlaceArea *)pMsg;
    vecTbUhomePlaceAreaList &vDataList = pMsgTable->getDataList();

    vecTbUhomePlaceAreaList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomePlaceAreaJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].parking_area_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 车道
int SendMsgToMq::Do_ParkingLane_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgParkingLane *pMsgTable = (MsgParkingLane *)pMsg;
    vecParkingLaneList &vDataList = pMsgTable->getDataList();

    vecParkingLaneList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackParkingLaneJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].lane_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }
    
    return SYS_ERR_SUCCESS;
}

// 出入口
int SendMsgToMq::Do_ParkingDoor_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgParkingDoor *pMsgTable = (MsgParkingDoor *)pMsg;
    vecParkingDoorList &vDataList = pMsgTable->getDataList();

    vecParkingDoorList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackParkingDoorJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].door_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 设备属性与属性值关系
int SendMsgToMq::Do_TbUhomeEquipAttrValRel_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeEquipmentAttrValRel *pMsgTable = (MsgTbUhomeEquipmentAttrValRel *)pMsg;
    vecTbUhomeEquipmentAttrValRelList &vDataList = pMsgTable->getDataList();

    vecTbUhomeEquipmentAttrValRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeEquipAttrValRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equipment_attr_val_rel_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 设备与属性关系
int SendMsgToMq::Do_TbUhomeEquipAttrRel_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeEquipmentAttrRel *pMsgTable = (MsgTbUhomeEquipmentAttrRel *)pMsg;
    vecTbUhomeEquipmentAttrRelList &vDataList = pMsgTable->getDataList();

    vecTbUhomeEquipmentAttrRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeEquipAttrRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].equipment_attr_val_rel_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 停车卡
int SendMsgToMq::Do_BillParkingCard_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgBillParkingCard *pMsgTable = (MsgBillParkingCard *)pMsg;
    vecBillParkingCardList &vDataList = pMsgTable->getDataList();

    vecBillParkingCardList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackBillParkingCardJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].card_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 卡类型授权信息
int SendMsgToMq::Do_ParkingCardTypeAuth_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgParkingCardTypeAuth *pMsgTable = (MsgParkingCardTypeAuth *)pMsg;
    vecParkingCardTypeAuthList &vDataList = pMsgTable->getDataList();

    vecParkingCardTypeAuthList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackParkingCardTypeAuthJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].card_type_auth_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 岗亭信息
int SendMsgToMq::Do_ParkingSentry_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgParkingSentry *pMsgTable = (MsgParkingSentry *)pMsg;
    vecParkingSentryList &vDataList = pMsgTable->getDataList();

    vecParkingSentryList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackParkingSentryJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].sentry_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 设备数据明细采集属性
int SendMsgToMq::Do_EquipTemplateAttr_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgEquipTemplateAttr *pMsgTable = (MsgEquipTemplateAttr *)pMsg;
    vecEquipmentDtTemplateDetailAttrList &vDataList = pMsgTable->getDataList();

    vecEquipmentDtTemplateDetailAttrList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackEquipTemplateAttrJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].dt_template_detail_attr_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 设备阀值采集明细属性
int SendMsgToMq::Do_EquipThresholdAttr_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgEquipThresholdAttr *pMsgTable = (MsgEquipThresholdAttr *)pMsg;
    vecEquipmentThresHoldAttrList &vDataList = pMsgTable->getDataList();

    vecEquipmentThresHoldAttrList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackEquipThresholdAttrJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].thresholdl_attr_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 月卡类型车位关系
int SendMsgToMq::Do_CardTypeParkingRel_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgCardTypeParkingRel *pMsgTable = (MsgCardTypeParkingRel *)pMsg;
    vecCardTypeParkingRelList &vDataList = pMsgTable->getDataList();

    vecCardTypeParkingRelList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackCardTypeParkingRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].rel_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 楼层表
int SendMsgToMq::Do_TbUhomeFloor_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgTbUhomeFloor *pMsgTable = (MsgTbUhomeFloor *)pMsg;
    vecStuTbUhomeFloorList &vDataList = pMsgTable->getDataList();

    vecStuTbUhomeFloorList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeFloorJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].floor_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 租赁空间资源表
int SendMsgToMq::Do_ResLease_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot)
{
    MsgResLease *pMsgTable = (MsgResLease *)pMsg;
    vecStuResLeaseList &vDataList = pMsgTable->getDataList();

    vecStuResLeaseList tmpDataList;
    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackResLeaseJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].res_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

//12-项目组织关系--新增位置信息
int SendMsgToMq::Do_OrgComRel_Position_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgPosition *pMsgTable = (MsgPosition *)pMsg;
    vecTbUhomeCommPosiList &vDataList = pMsgTable->getDataList();

    vecTbUhomeCommPosiList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackOrgComRelPositionMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].position_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 60-账目信息
int SendMsgToMq::Do_AcctItemType_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgAcctItemType *pMsgTable = (MsgAcctItemType *)pMsg;
    vecAcctItemTypeList &vDataList = pMsgTable->getDataList();

    vecAcctItemTypeList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackAcctItemTypeJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].AcctItemTypeId);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 61-费用科目组信息
int SendMsgToMq::Do_FeeGroupType_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgFeeGroupType *pMsgTable = (MsgFeeGroupType *)pMsg;
    vecFeeGroupTypeList &vDataList = pMsgTable->getDataList();

    vecFeeGroupTypeList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackFeeGroupTypeJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].feeGroupTypeId);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;    
}

// 62-费用科目
int SendMsgToMq::Do_FeeItemType_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgFeeItemType *pMsgTable = (MsgFeeItemType *)pMsg;
    vecFeeItemTypeList &vDataList = pMsgTable->getDataList();

    vecFeeItemTypeList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackFeeItemTypeJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].feeItemTypeId);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;    
}

// 63-账目类型与费用科目关系
int SendMsgToMq::Do_BillAcctFeeItem_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgBillAcctFeeItem *pMsgTable = (MsgBillAcctFeeItem *)pMsg;
    vecBillAcctFeeItemList &vDataList = pMsgTable->getDataList();

    vecBillAcctFeeItemList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackBillAcctFeeItemJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].seqId);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;    
}

// 64-省市区字典表
int SendMsgToMq::Do_TbUhomeRegion_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgTbUhomeRegion *pMsgTable = (MsgTbUhomeRegion *)pMsg;
    vecTbUhomeRegionList &vDataList = pMsgTable->getDataList();

    vecTbUhomeRegionList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackTbUhomeRegionJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%ld]", tmpDataList[0].regionId);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;  
}

int SendMsgToMq::Do_PersonBlackWhite_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgPersonBlackWhite *pMsgTable = (MsgPersonBlackWhite *)pMsg;
    vecPersonBlackWhiteList &vDataList = pMsgTable->getDataList();

    vecPersonBlackWhiteList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackPersonBlackWhiteJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;  
}


// 土地
int SendMsgToMq::Do_Blank_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgBlank *pMsgTable = (MsgBlank *)pMsg;
    vecBlankList &vDataList = pMsgTable->getDataList();

    vecBlankList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackBlankJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].blank_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 公共区域
int SendMsgToMq::Do_PubArea_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgPubArea *pMsgTable = (MsgPubArea *)pMsg;
    vecPubAreaList &vDataList = pMsgTable->getDataList();

    vecPubAreaList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackPubAreaJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].pubarea_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 场地资源
int SendMsgToMq::Do_Field_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgField *pMsgTable = (MsgField *)pMsg;
    vecFieldList &vDataList = pMsgTable->getDataList();

    vecFieldList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackFieldJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].field_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

    return SYS_ERR_SUCCESS;
}

// 广告位资源
int SendMsgToMq::Do_Billboard_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgBillboard *pMsgTable = (MsgBillboard *)pMsg;
    vecBillboardList &vDataList = pMsgTable->getDataList();

    vecBillboardList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackBillboardJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].billboard_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

	return SYS_ERR_SUCCESS;
}

int SendMsgToMq::Do_Door_Admin_User_Access_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
	// 获取变更的数据列表
    MsgDoorAdminUserAccess *pMsgTable = (MsgDoorAdminUserAccess *)pMsg;
	vecDoorAdminUserAccessTabList &vDataList = pMsgTable->getDataList();

	vecDoorAdminUserAccessTabList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
		string strJsonMsg;
		int iRet = PackDoorAdminUserAccessJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
			LOG_DEBUG("Package json msg empty [%s]", tmpDataList[0].accessId.c_str());
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

	return SYS_ERR_SUCCESS;
}

int SendMsgToMq::Do_Door_User_Access_Full_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
	// 获取变更的数据列表
	MsgDoorUserAccessFull *pMsgTable = (MsgDoorUserAccessFull *)pMsg;
	vecDoorUserAccessFullTabList &vDataList = pMsgTable->getDataList();

	vecDoorUserAccessFullTabList tmpDataList;

	for (int i = 0; i < vDataList.size(); ++i)
	{
		//拆分消息
		tmpDataList.clear();
		tmpDataList.push_back(vDataList[i]);
		string strJsonMsg;
		int iRet = PackDoorUserAccessFullJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
		if (iRet != SYS_ERR_SUCCESS)
		{
			LOG_DEBUG("Package json msg empty [%s]", tmpDataList[0].accessId.c_str());
			//return iRet;
			continue;
		}

		iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
		if (iRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("Send Msg to RocketMq error");
			return iRet;
		}
	}

	return SYS_ERR_SUCCESS;
}

int SendMsgToMq::Do_Cust_Visit_Log_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
	// 获取变更的数据列表
	MsgCustVisitLog *pMsgTable = (MsgCustVisitLog *)pMsg;
	vecstCustVisitLogTabList &vDataList = pMsgTable->getDataList();

	vecstCustVisitLogTabList tmpDataList;

	for (int i = 0; i < vDataList.size(); ++i)
	{
		//拆分消息
		tmpDataList.clear();
		tmpDataList.push_back(vDataList[i]);
		string strJsonMsg;
		int iRet = PackCustVisitLogJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
		if (iRet != SYS_ERR_SUCCESS)
		{
			LOG_DEBUG("Package json msg empty [%s]", tmpDataList[0].custVisitId.c_str());
			//return iRet;
			continue;
		}

		iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
		if (iRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("Send Msg to RocketMq error");
			return iRet;
		}
	}

	return SYS_ERR_SUCCESS;
}


// 岗位信息
int SendMsgToMq::Do_Post_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgPost *pMsgTable = (MsgPost *)pMsg;
    vecPostList &vDataList = pMsgTable->getDataList();

    vecPostList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackPostJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].post_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

	return SYS_ERR_SUCCESS;

}

// 人员与岗位关系
int SendMsgToMq::Do_UserPostRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgUserPostRel *pMsgTable = (MsgUserPostRel *)pMsg;
    vecUserPostRelList &vDataList = pMsgTable->getDataList();

    vecUserPostRelList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackUserPostRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%d]", tmpDataList[0].rel_id);
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

	return SYS_ERR_SUCCESS;

}

// 设备属性与组织机构关系表
int SendMsgToMq::Do_EquipmentAttrOrganRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
	// 获取变更的数据列表
	MsgEquipmentAttrOrganRel *pMsgTable = (MsgEquipmentAttrOrganRel *)pMsg;
	vecEquipmentAttrOrganRelList &vDataList = pMsgTable->getDataList();

	vecEquipmentAttrOrganRelList tmpDataList;

	for (int i = 0; i < vDataList.size(); ++i)
	{
		//拆分消息
		tmpDataList.clear();
		tmpDataList.push_back(vDataList[i]);
		string strJsonMsg;
		int iRet = PackEquipmentAttrOrganRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
		if (iRet != SYS_ERR_SUCCESS)
		{
			LOG_DEBUG("Package json msg empty [%s]", tmpDataList[0].equipment_attr_organ_rel_id.c_str());
			//return iRet;
			continue;
		}

		iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
		if (iRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("Send Msg to RocketMq error");
			return iRet;
		}
	}

	return SYS_ERR_SUCCESS;

}

// 设备类型与组织机构关系
int SendMsgToMq::Do_EquipmentOrganRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot)
{
    // 获取变更的数据列表
    MsgEquipmentOrganRel *pMsgTable = (MsgEquipmentOrganRel *)pMsg;
    vecEquipmentOrganRelList &vDataList = pMsgTable->getDataList();

    vecEquipmentOrganRelList tmpDataList;

    for (int i = 0; i < vDataList.size(); ++i)
    {
        //拆分消息
        tmpDataList.clear();
        tmpDataList.push_back(vDataList[i]);
        string strJsonMsg;
        int iRet = PackEquipmentOrganRelJsonMsg(sRetMsgRoot, tmpDataList, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("Package json msg empty [%s]", tmpDataList[0].equipment_organ_rel_id.c_str());
            //return iRet;
            continue;
        }

        iRet = SendJsonMsgToMq(sRetMsgRoot.strBaseCode, sRetMsgRoot.strDataArea, sRetMsgRoot.iMsgOrganId, strJsonMsg);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_ERROR("Send Msg to RocketMq error");
            return iRet;
        }
    }

	return SYS_ERR_SUCCESS;

}

// Json报文组装函数begin
// 创建组织机构Json报文
// organ
int SendMsgToMq::PackOrganJsonMsg(stuRetMsgRoot& stuMsgRoot, vecOrganList& vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode"  , stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea"  , stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID"  , stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    // 添加data元素
    for (vecOrganList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id,0))
        {
            continue;
        }

		stuMsgRoot.iMsgOrganId = it->organ_id;
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId", it->organ_id, allocator);                // 组织机构ID
            string strOrgType;
            ChgOrgTypeMap(it->orgtype, strOrgType);
            object.AddMember("organType", strOrgType.c_str(), allocator);        // 机构类型
            object.AddMember("organStatus", it->status, allocator);              // 机构状态：0无效 1有效
            object.AddMember("organName", it->name.c_str(), allocator);          // 组织机构名称
            object.AddMember("organPyName", it->py_name.c_str(), allocator);     // 组织机构拼音名称
            object.AddMember("organRegion", it->region_code.c_str(), allocator); // 机构所属地区
            object.AddMember("organPY", "", allocator);                          // 拼音编写
            object.AddMember("relation", 0, allocator);                          // 关系
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->update_time.c_str(), allocator);  // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->create_time.c_str(), allocator);  // 创建时间
            }

            // 查询实体组织机构表
            stuTbUhomeOrganTab stuTbUhomeOrganInf;
            iRet = sdb.QueryTbUhomeOrganInf(it->organ_id, stuTbUhomeOrganInf);
            if(iRet == 0)
            {
                object.AddMember("organAdress", stuTbUhomeOrganInf.address.c_str(), allocator);          // 机构地址
                object.AddMember("organTel", stuTbUhomeOrganInf.tel.c_str(), allocator);                 // 联系电话
                object.AddMember("organDesc", stuTbUhomeOrganInf.description.c_str(), allocator);        // 描述
                object.AddMember("organTax", stuTbUhomeOrganInf.tax_code.c_str(), allocator);            // 纳税描述
                object.AddMember("organTaxId", stuTbUhomeOrganInf.tax_person_code.c_str(), allocator);   // 纳税人识别号
            }

            // 查询组织机构关系表
            stuOrganRelTab stuOrganRelInf;
            iRet = sdb.QueryOrganRelInf(it->organ_id, stuOrganRelInf);
            if(iRet == 0)
            {
                object.AddMember("organCode", stuOrganRelInf.organ_code.c_str(), allocator);    // 组织机构编码
                object.AddMember("parOrganId", stuOrganRelInf.par_id, allocator);               // 父节点ID
            }
			
			object.AddMember("thirdOrganId", it->e_organ_id.c_str(), allocator);          		// 第三方组织机构id
        }
        else
        {
            object.AddMember("organId", it->organ_id, allocator);               // 组织机构ID
            object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }

    // 判断数组是否为空
    if(array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_community
int SendMsgToMq::PackCommunityJsonMsg(stuRetMsgRoot & stuMsgRoot, vecTbUhomeCommList & vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);

    // 添加data元素
    for (vecTbUhomeCommList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId", it->community_id, allocator);                      // 项目ID

            object.AddMember("organName", it->name.c_str(), allocator);                    // 项目名称
            object.AddMember("organPy", it->py_sname.c_str(), allocator);                  // 项目拼音名称
            object.AddMember("organAddress", it->address.c_str(), allocator);              // 地址
            object.AddMember("organStatus", it->status, allocator);                        // 状态
            object.AddMember("startBuildDate", it->build_time.c_str(), allocator);         // 开始创建时间
            object.AddMember("completeDate", it->take_over_begin_time.c_str(), allocator); // 竣工时间
            object.AddMember("checkInDate", it->first_join_date.c_str(), allocator);       // 入伙时间
            object.AddMember("totalArea", it->total_area.c_str(), allocator);              // 占地总面积
            object.AddMember("buildArea", it->build_area.c_str(), allocator);              // 建筑总面积
            object.AddMember("description", it->description.c_str(), allocator);           // 描述
            object.AddMember("serviceId", it->community_id, allocator);                    // 管理处ID
            object.AddMember("organCode", it->community_type.c_str(), allocator);          // 项目业态编码
            object.AddMember("chargeType", it->charge_type, allocator);                    // 收费方式
            object.AddMember("organRegion", it->region, allocator);                        // 机构所属地区
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->update_time.c_str(), allocator);        // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->create_time.c_str(), allocator);        // 创建时间
            }

			std::vector<long> idList;
			std::map<long,string> mThird;
			string strThirdVirtualOrganId = "";
			string strThirdParOrganId = "";
			
            // 查询项目和组织机构关系表
            stuOrganComRelTab stuOrganComRelInf;
            iRet = sdb.QueryOrganComRelInf(it->community_id, stuOrganComRelInf);
            if (iRet == 0)
            {
                object.AddMember("virtualOrganId", stuOrganComRelInf.virtua_organ_id, allocator);   // 项目所属组织机构
                object.AddMember("parOrganId", stuOrganComRelInf.organ_id, allocator);              // 组织机构父id
                object.AddMember("organCommunityRelStatus", stuOrganComRelInf.status, allocator);   // 组织机构项目关联关系状态状态

				idList.push_back(stuOrganComRelInf.virtua_organ_id);
				idList.push_back(stuOrganComRelInf.organ_id);
				
				iRet = sdb.QueryOrganThirdIdMap(idList,mThird);
				if(iRet == 0)
				{
					std::map<long,string>::iterator iter1 = mThird.find(stuOrganComRelInf.virtua_organ_id);
					if(iter1 != mThird.end())
					{
						strThirdVirtualOrganId = iter1->second;
					}

					std::map<long,string>::iterator iter2 = mThird.find(stuOrganComRelInf.organ_id);
					if(iter2 != mThird.end())
					{
						strThirdParOrganId = iter2->second;
					}
				}
            }

			object.AddMember("thirdVirtualOrganId", strThirdVirtualOrganId.c_str(), allocator);  	//项目所属组织机构的第三方id
			object.AddMember("thirdParOrganId", strThirdParOrganId.c_str(), allocator);   			//组织机构父id的第三方id		
			object.AddMember("thirdCommunityId", it->thirdCommunityId.c_str(), allocator);          // 第三方项目id
            
            object.AddMember("province", it->province, allocator);                                  // 省
            object.AddMember("city", it->city, allocator);                                          // 市
			object.AddMember("street", it->street, allocator);                                     // 市
			object.AddMember("code", it->code.c_str(), allocator);                                     // 街道
        }
        else
        {
            object.AddMember("organId", it->community_id, allocator);                       // 项目ID
            object.AddMember("changeTime", it->update_time.c_str(), allocator);             // 更新时间
            object.AddMember("thirdCommunityId", it->thirdCommunityId.c_str(), allocator);  // 第三方项目id

			std::vector<long> idList;
			std::map<long,string> mThird;
			string strThirdVirtualOrganId = "";
			string strThirdParOrganId = "";
			
            // 查询项目和组织机构关系表
            stuOrganComRelTab stuOrganComRelInf;
            iRet = sdb.QueryOrganComRelInf(it->community_id, stuOrganComRelInf);
            if (iRet == 0)
            {
                object.AddMember("virtualOrganId", stuOrganComRelInf.virtua_organ_id, allocator); // 项目所属组织机构
                object.AddMember("parOrganId", stuOrganComRelInf.organ_id, allocator);            // 组织机构父id
                object.AddMember("organCommunityRelStatus", stuOrganComRelInf.status, allocator); // 组织机构项目关联关系状态状态

				idList.push_back(stuOrganComRelInf.virtua_organ_id);
				idList.push_back(stuOrganComRelInf.organ_id);
				
				iRet = sdb.QueryOrganThirdIdMap(idList,mThird);
				if(iRet == 0)
				{
					std::map<long,string>::iterator iter1 = mThird.find(stuOrganComRelInf.virtua_organ_id);
					if(iter1 != mThird.end())
					{
						strThirdVirtualOrganId = iter1->second;
					}

					std::map<long,string>::iterator iter2 = mThird.find(stuOrganComRelInf.organ_id);
					if(iter2 != mThird.end())
					{
						strThirdParOrganId = iter2->second;
					}
				}
            }

			object.AddMember("thirdVirtualOrganId", strThirdVirtualOrganId.c_str(), allocator); //项目所属组织机构的第三方id
			object.AddMember("thirdParOrganId", strThirdParOrganId.c_str(), allocator);   		//组织机构父id的第三方id	
        }
		
        // 增加到数组节点中
        array.PushBack(object, allocator);
    }

    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_community_position
int SendMsgToMq::PackPositionJsonMsg(stuRetMsgRoot & stuMsgRoot, vecTbUhomeCommPosiList & vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    // 查询数据库

    // 添加data元素
    for (vecTbUhomeCommPosiList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId", it->community_id, allocator);                  // 项目ID
            object.AddMember("positionId", it->position_id, allocator);                // 位置ID
            object.AddMember("positionClass", it->position_type, allocator);           // 位置分类
            object.AddMember("positionType", it->sub_position_type, allocator);        // 位置类型
            object.AddMember("picture", it->position_picture_path.c_str(), allocator); // 位置图片路径
            object.AddMember("remark", it->description.c_str(), allocator);            // 描述
            object.AddMember("positionName", it->position_name.c_str(), allocator);    // 位置名称
            object.AddMember("status", it->state, allocator);                          // 状态
            object.AddMember("ObjId", it->objId.c_str(), allocator);
            object.AddMember("up_position_id", it->up_position_id, allocator); // 父位置id
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->modify_date.c_str(), allocator);    // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->create_date.c_str(), allocator);    // 创建时间
            }

            // 查询区域位置对应表
            stuAreaPositionTab stuAreaPositionInf;
            iRet = sdb.QueryAreaPositionInf(it->community_id, it->position_id, stuAreaPositionInf);
            if( iRet == 0)
            {
                object.AddMember("areaId", stuAreaPositionInf.area_id, allocator);     // 区域ID
            }
            else
            {
                object.AddMember("areaId", "", allocator);     // 区域ID
            }
        }
        else
        {
            object.AddMember("positionId", it->position_id, allocator);                // 位置ID
            object.AddMember("changeTime", it->modify_date.c_str(), allocator);        // 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_area
int SendMsgToMq::PackAreaJsonMsg(stuRetMsgRoot & stuMsgRoot, vecTbUhomeAreaList & vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);

    // 添加data元素
    for (vecTbUhomeAreaList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId", it->community_id, allocator);           // 项目ID
            object.AddMember("areaId", it->area_id, allocator);                 // 区域ID
            object.AddMember("areaName", it->name.c_str(), allocator);          // 区域名称
            object.AddMember("status", it->status, allocator);                  // 状态
            object.AddMember("butlerName", it->butler_name.c_str(), allocator); // 管家名称
            object.AddMember("butlerTel", it->butler_tel.c_str(), allocator);   // 管家电话
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->create_time.c_str(), allocator); // 创建时间
            }
        }
        else
        {
            object.AddMember("areaId", it->area_id, allocator);                 // 区域ID
            object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_build
int SendMsgToMq::PackBuildJsonMsg(stuRetMsgRoot & stuMsgRoot, vecTbUhomeBuildList & vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);

    // 添加data元素
    for (vecTbUhomeBuildList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId"    , it->community_id, allocator);         // 项目ID
            object.AddMember("buildId"    , it->build_id, allocator);             // 楼栋ID
            object.AddMember("areaId"     , it->area_id, allocator);              // 区域ID
            object.AddMember("buildStatus", it->status, allocator);               // 楼栋状态
            object.AddMember("buildName"  , it->name.c_str(), allocator);         // 楼栋名称
            object.AddMember("buildFloor" , it->build_floor, allocator);          // 楼栋层数
            object.AddMember("buildCode"  , it->code.c_str(), allocator);         // 楼栋编码
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->create_time.c_str(), allocator); // 创建时间
            }
            object.AddMember("thirdBuildId"  , it->thirdBuildId.c_str(), allocator);// 第三方楼栋Id
			object.AddMember("buildHouseType"  , it->build_house_type.c_str(), allocator);//

        }
        else
        {
            object.AddMember("organId"   , it->community_id, allocator);                // 项目ID
            object.AddMember("buildId"   , it->build_id, allocator);                    // 楼栋ID
            object.AddMember("changeTime", it->update_time.c_str(), allocator);         // 更新时间
            object.AddMember("thirdBuildId"  , it->thirdBuildId.c_str(), allocator);    // 第三方楼栋Id
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }
    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_build_unit
int SendMsgToMq::PackUnitJsonMsg(stuRetMsgRoot & stuMsgRoot, vecTbUhomeBuildUnitList & vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    // 查询数据库

    // 添加data元素
    for (vecTbUhomeBuildUnitList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        stuTbUhomeBuildTab stuTbUhomeBuildInf;
        iRet = sdb.QueryBuildInf(it->build_sid, stuTbUhomeBuildInf);
        if( iRet != SYS_ERR_SUCCESS)
        {
            continue;
        }

        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, stuTbUhomeBuildInf.community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(stuTbUhomeBuildInf.community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("unitId", it->sid, allocator);                          // 楼栋ID
            object.AddMember("buildId", it->build_sid, allocator);                   // 单元ID
            object.AddMember("unitName", it->unit_name.c_str(), allocator);          // 单元名称
            object.AddMember("unitStatus", it->status, allocator);                   // 单元状态
            object.AddMember("changeTime", it->syn_time.c_str(), allocator);         // 更新时间
            object.AddMember("organId", stuTbUhomeBuildInf.community_id, allocator); // 项目ID
            object.AddMember("unitCode", it->code.c_str(), allocator);               // 单元编码
            object.AddMember("thirdUnitId", it->thirdUnitId.c_str(), allocator);     // 第三方单元Id
        }
        else
        {
            object.AddMember("unitId", it->sid, allocator);                          // 楼栋ID
            object.AddMember("changeTime", it->syn_time.c_str(), allocator);         // 更新时间
            object.AddMember("thirdUnitId", it->thirdUnitId.c_str(), allocator);     // 第三方单元Id
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_house
int SendMsgToMq::PackHouseJsonMsg(stuRetMsgRoot & stuMsgRoot, vecTbUhomeHouseList & vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);

    // 添加data元素
    for (vecTbUhomeHouseList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            int iRoomStatus = 0;
            int iHouseType = 0;
            // 房屋状态映射转换
            ChgHouseStatusMap(it->house_status, iRoomStatus);
            // 房屋类型映射转换
            ChgHouseTypeMap(it->house_type, iHouseType);

            object.AddMember("organId", it->community_id, allocator);              // 项目ID
            object.AddMember("buildId", it->build_id, allocator);                  // 楼栋ID
            object.AddMember("unitId", it->unit_id, allocator);                    // 单元ID
            object.AddMember("houseId", it->house_id, allocator);                  // 房屋ID
            object.AddMember("roomNo", it->room_no.c_str(), allocator);            // 房号
            object.AddMember("floor", it->floor, allocator);                       // 楼层
            object.AddMember("billArea", it->bill_area, allocator);                // 计费面积
            object.AddMember("buildArea", it->area, allocator);                    // 建筑面积
            object.AddMember("roomType", it->house_category.c_str(), allocator);   // 房屋业态编码
            object.AddMember("mainHouseId", it->main_house_id, allocator);         // 主房屋ID
            object.AddMember("subHouseId", it->sub_house_id, allocator);           // 从房屋ID
            object.AddMember("roomStatus", iRoomStatus, allocator);                // 房屋状态
            object.AddMember("houseType", iHouseType, allocator);                  // 房屋类型编码
            object.AddMember("roomStatusSec", it->status_type.c_str(), allocator); // 房屋子状态
            object.AddMember("status", it->status, allocator);                     // 状态
            object.AddMember("houseCode", it->code.c_str(), allocator);            // 房屋编码
            object.AddMember("useArea", it->use_area, allocator);                  // 使用面积
            object.AddMember("floor_id", it->floor_id, allocator);                 // 楼层id
			object.AddMember("virtualFlag", it->virtual_flag, allocator);                 //
			object.AddMember("purposeType", it->purposeType, allocator);                 //
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->update_time.c_str(), allocator);// 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->create_time.c_str(), allocator);// 创建时间
            }
			object.AddMember("houseName", it->house_name.c_str(), allocator); 		// 房屋名称（楼栋+单元+房号）
            object.AddMember("thirdHouseId", it->thirdHouseId.c_str(), allocator); // 第三方房屋Id            
            object.AddMember("resType", it->resType, allocator);                   // 资源类型
            object.AddMember("innerArea", it->innerArea, allocator);               // 套内面积
            object.AddMember("shareArea", it->shareArea, allocator);               // 分摊面积
            object.AddMember("basementArea", it->basementArea, allocator);         // 地下室面积
            object.AddMember("salesArea", it->salesArea, allocator);               // 销售面积
            object.AddMember("gardenArea", it->gardenArea, allocator);             // 花园面积
        }
        else
        {
            object.AddMember("houseId", it->house_id, allocator);                   // 房屋ID
            object.AddMember("changeTime", it->update_time.c_str(), allocator);     // 更新时间
            object.AddMember("thirdHouseId", it->thirdHouseId.c_str(), allocator);  // 第三方房屋Id 
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }

    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    FloatFixWriter<StringBuffer>  writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_admin_user
int SendMsgToMq::PackUserJsonMsg(stuRetMsgRoot & stuMsgRoot, vecTbUhomeAdminUserList & vecList, string& retJsonMsg)
{
	servicedb sdb(DB_NUM0, false);
	servicedb sdb2(DB_NUM2, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取一级物业
    int topOrganId=0;
    string companyCode="";
	int iRet = sdb2.getTopOrganIdBybaseCode(stuMsgRoot.strBaseCode,topOrganId);
	if(SYS_ERR_SUCCESS != iRet || 0 == topOrganId)
	{
		LOG_WARN("get top organ id ERROR baseCode = [%s] ORGAN_ID = [%d]", stuMsgRoot.strBaseCode.c_str(),topOrganId);
	}
    else
    {
        //获取company_code        
        iRet = sdb.getCompanyCode(topOrganId, companyCode);
        if (SYS_ERR_SUCCESS != iRet && SYS_DB_QUERY_NOTFOUND != iRet)
        {
            LOG_ERROR("get company code error organ id = [%d]", topOrganId);
            return SYS_ERR_FAILED;
        }
    }
    
    // 添加data元素
    for (vecTbUhomeAdminUserList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {	
		stuMsgRoot.iMsgOrganId = it->organ_id;
				
        if(SubscribeAuth::getInstance()->isExitLocationCode(stuMsgRoot.strBaseCode))// 查找映射表中是否存在baseCode
        {
            if(SubscribeAuth::getInstance()->authByLocationCode(stuMsgRoot.strBaseCode, it->locationCode))// 查看locationCode与baseCode关系是否满足
            {
                // 组装data节点数据
                Value object(kObjectType);
                
                if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
                    (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
                {
                    object.AddMember("organId", it->organ_id, allocator);               // 组织机构ID
                    object.AddMember("userId", it->user_id, allocator);                 // 员工ID
                    object.AddMember("name", it->name.c_str(), allocator);              // 员工姓名
                    object.AddMember("picture", it->ico.c_str(), allocator);            // 图片地址
                    object.AddMember("tel", it->tel.c_str(), allocator);                // 电话
                    
                    //去掉工号前缀
                    string tmpJobNumber = it->job_number;
                    if (tmpJobNumber.length() > 0 && companyCode.length() > 0 && tmpJobNumber.length() > companyCode.length())
                    {
                        string::size_type pos = tmpJobNumber.find_first_of(companyCode);
                
                        if (pos == 0)
                        {
                            it->job_number = tmpJobNumber.substr(companyCode.length());
                        }
                    }
                    object.AddMember("jobNumber", it->job_number.c_str(), allocator);   // 工号
                    object.AddMember("email", it->email.c_str(), allocator);            // 邮箱
                    object.AddMember("sex", it->sex, allocator);                        // 性别
                    object.AddMember("status", it->status, allocator);                  // 员工状态
                    object.AddMember("address", it->address.c_str(), allocator);        // 地址
                    object.AddMember("identity", it->identity.c_str(), allocator);      // 身份证号
                    object.AddMember("isButler", it->is_butler, allocator);             // 是否管家员工
                    object.AddMember("staffType", it->staff_type, allocator);           // 1:正式员工;2:劳务外包
                    if (it->ico.empty())
                    {
                        object.AddMember("havePic", 0, allocator);            // 是否有图片 0-无
                    }
                    else
                    {
                        object.AddMember("havePic", 1, allocator);            // 是否有图片 1-有
                    }

					string picContent = "";
					if(!it->ico.empty())
					{
						picContent = "replaceimg->" + it->ico + "<-replaceimg";
					}		
					object.AddMember("picContent", picContent.c_str(), allocator); 	//由消费者替换为图片内容base64
					
					object.AddMember("userFace", it->userFace.c_str(), allocator);		//人脸通行证图片地址
					string userFaceContent = "";
					if(!it->userFace.empty())
					{
						userFaceContent = "replaceimg->" + it->userFace + "<-replaceimg";
					}
					object.AddMember("userFaceContent", userFaceContent.c_str(), allocator);		//人脸通行证图片地址


                    if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
                    {
                        object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
                    }
                    else
                    {
                        object.AddMember("changeTime", it->create_time.c_str(), allocator); // 创建时间
                    }
                
                    // 职业名称
                    string jobName = "";
					iRet = sdb.getJobNameByUserId(it->user_id,it->jobid, jobName);
                    if (iRet == SYS_ERR_SUCCESS)
                    {
                        if(jobName.length() > 0)
                        {
                            object.AddMember("job", jobName.c_str(), allocator); // 职位
                        }
                    }
                
                    // 组织机构信息
                    stuOrganTab stuOrganInf;
                    iRet = sdb.QueryOrganInf(it->organ_id, stuOrganInf);
                    if (iRet == 0)
                    {
                        object.AddMember("department", stuOrganInf.name.c_str(), allocator); // 员工归属部门名称
                    }
                    object.AddMember("locationCode", it->locationCode.c_str(), allocator);                 // 常住地编码
                    object.AddMember("locationAddr", it->locationAddr.c_str(), allocator);                 // 常住地地址
					object.AddMember("thirdUserId", it->e_user_id.c_str(), allocator);
					object.AddMember("userLevel", it->user_level.c_str(), allocator);		// 职级	
					object.AddMember("positionType", it->position_type.c_str(), allocator);// 职级类型
					object.AddMember("persg", it->persg.c_str(), allocator);				// 用工关系
					object.AddMember("userTitle", it->user_title.c_str(), allocator);		// 职称
					object.AddMember("keyPosition", it->key_position.c_str(), allocator);	// 关键岗
					object.AddMember("eduId", it->edu_id, allocator);               		// 学历id
					object.AddMember("acctCode", it->acct_code.c_str(), allocator);	// 员工财务编码
					object.AddMember("acctBelong", it->acct_belong.c_str(), allocator);	// 员工财务归属
                }
                else
                {
                    object.AddMember("userId", it->user_id, allocator);                 // 员工ID
                    object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
                }
                				
                // 增加到数组节点中
                array.PushBack(object, allocator);   

            }
            else
            {
                LOG_INFO("[%s] is not needed", it->locationCode.c_str());
                continue;
            }
        }
        else
        {
            LOG_INFO("No baseCode named [%s] in LocationCodeMap", stuMsgRoot.strBaseCode.c_str());
            // 过滤数据
            if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id,0))
            {
                continue;
            }
            // 组装data节点数据
            Value object(kObjectType);

            if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
                (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
            {
                object.AddMember("organId", it->organ_id, allocator);               // 组织机构ID
                object.AddMember("userId", it->user_id, allocator);                 // 员工ID
                object.AddMember("name", it->name.c_str(), allocator);              // 员工姓名
                object.AddMember("picture", it->ico.c_str(), allocator);            // 图片地址
                object.AddMember("tel", it->tel.c_str(), allocator);                // 电话
                
                //去掉工号前缀
                string tmpJobNumber = it->job_number;
                if (tmpJobNumber.length() > 0 && companyCode.length() > 0 && tmpJobNumber.length() > companyCode.length())
                {
                    string::size_type pos = tmpJobNumber.find_first_of(companyCode);

                    if (pos == 0)
                    {
                        it->job_number = tmpJobNumber.substr(companyCode.length());
                    }
                }
                object.AddMember("jobNumber", it->job_number.c_str(), allocator);   // 工号
                object.AddMember("email", it->email.c_str(), allocator);            // 邮箱
                object.AddMember("sex", it->sex, allocator);                        // 性别
                object.AddMember("status", it->status, allocator);                  // 员工状态
                object.AddMember("address", it->address.c_str(), allocator);        // 地址
                object.AddMember("identity", it->identity.c_str(), allocator);      // 身份证号
                object.AddMember("isButler", it->is_butler, allocator);             // 是否管家员工
                object.AddMember("staffType", it->staff_type, allocator);           // 1:正式员工;2:劳务外包
                if (it->ico.empty())
                {
                    object.AddMember("havePic", 0, allocator);            // 是否有图片 0-无
                }
                else
                {
                    object.AddMember("havePic", 1, allocator);            // 是否有图片 1-有
                }

				string picContent = "";
				if(!it->ico.empty())
				{
					picContent = "replaceimg->" + it->ico + "<-replaceimg";
				}
				object.AddMember("picContent", picContent.c_str(), allocator); 	//由消费者替换为图片内容base64

				object.AddMember("userFace", it->userFace.c_str(), allocator);		//人脸通行证图片地址
				string userFaceContent = "";
				if(!it->userFace.empty())
				{
					userFaceContent = "replaceimg->" + it->userFace + "<-replaceimg";
				}
				object.AddMember("userFaceContent", userFaceContent.c_str(), allocator);		//人脸通行证图片地址


                if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
                {
                    object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
                }
                else
                {
                    object.AddMember("changeTime", it->create_time.c_str(), allocator); // 创建时间
                }

                // 职业名称
                string jobName = "";
				iRet = sdb.getJobNameByUserId(it->user_id,it->jobid, jobName);
                if (iRet == SYS_ERR_SUCCESS)
                {
                    if(jobName.length() > 0)
                    {
                        object.AddMember("job", jobName.c_str(), allocator); // 职位
                    }
                }

                // 组织机构信息
                stuOrganTab stuOrganInf;
                iRet = sdb.QueryOrganInf(it->organ_id, stuOrganInf);
                if (iRet == 0)
                {
                    object.AddMember("department", stuOrganInf.name.c_str(), allocator); // 员工归属部门名称
                }
                object.AddMember("locationCode", it->locationCode.c_str(), allocator);                 // 常住地编码
                object.AddMember("locationAddr", it->locationAddr.c_str(), allocator);                 // 常住地地址
                object.AddMember("thirdUserId", it->e_user_id.c_str(), allocator);					   // 第三方员工id
				object.AddMember("userLevel", it->user_level.c_str(), allocator);		// 职级	
				object.AddMember("positionType", it->position_type.c_str(), allocator); // 职级类型	
				object.AddMember("persg", it->persg.c_str(), allocator);				// 用工关系
				object.AddMember("userTitle", it->user_title.c_str(), allocator);		// 职称
				object.AddMember("keyPosition", it->key_position.c_str(), allocator);	// 关键岗
				object.AddMember("eduId", it->edu_id, allocator);               		// 学历id
				object.AddMember("acctCode", it->acct_code.c_str(), allocator);	// 员工财务编码
				object.AddMember("acctBelong", it->acct_belong.c_str(), allocator);	// 员工财务归属
            }
            else
            {
                object.AddMember("userId", it->user_id, allocator);                 // 员工ID
                object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
            }
			
            // 增加到数组节点中
            array.PushBack(object, allocator);        
        }        

    }
    // 判断数组是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }
    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// customer
int SendMsgToMq::PackCustomerJsonMsg(stuRetMsgRoot & stuMsgRoot, vecCustomerList & vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);

    // 添加data元素
    for (vecCustomerList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0) )
        {
            object.AddMember("organId", it->community_id, allocator);            // 项目ID
            object.AddMember("createDate", it->crt_time.c_str(), allocator);     // 创建时间
            object.AddMember("persionId", it->person_id, allocator);             // 自然人ID
            object.AddMember("custId", it->cust_id, allocator);                  // 客户ID
            object.AddMember("userId", it->user_id, allocator);                  // 用户ID
            object.AddMember("name", it->cust_name.c_str(), allocator);          // 客户姓名
            object.AddMember("tel1", it->cust_phone.c_str(), allocator);         // 电话1
            object.AddMember("tel2", it->contact_phone.c_str(), allocator);      // 电话2
            object.AddMember("address", it->address.c_str(), allocator);         // 地址
            object.AddMember("email", it->email.c_str(), allocator);             // 电子邮件
            object.AddMember("custDesc", it->cust_desc.c_str(), allocator);      // 客户描述
            object.AddMember("custLevel", it->cust_level, allocator);            // 客户等级
            object.AddMember("custCode", it->cust_code.c_str(), allocator);      // 客户编码
            object.AddMember("custSource", it->cust_source.c_str(), allocator);  // 客户来源
            object.AddMember("custStatus", it->cust_state, allocator);           // 客户状态

			string picContent = "";
			if(!it->photo_path.empty())
			{
				picContent = "replaceimg->" + it->photo_path + "<-replaceimg";
			}
			object.AddMember("picUrl", it->photo_path.c_str(), allocator); 	//图片url
			object.AddMember("picContent", picContent.c_str(), allocator); 	//由消费者替换为图片base64内容
			
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->mod_time.c_str(), allocator); // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->crt_time.c_str(), allocator); // 创建时间
            }

            object.AddMember("sex", it->sex, allocator);                          // 性别
            object.AddMember("cardNbr", it->certi_nbr.c_str(), allocator);        // 证件号码
            object.AddMember("custerclass", it->cust_pub_type.c_str(), allocator);// 客户分类
            object.AddMember("birthday", it->birthday.c_str(), allocator);        // 生日
            object.AddMember("workTel", it->cust_work_phone.c_str(), allocator);  // 工作电话
            object.AddMember("cardType", it->certi_type, allocator);              // 证件类型
            
            object.AddMember("thirdCustId", it->thirdCustId.c_str(), allocator); // 第三方客户id

			object.AddMember("strategyType", it->strategy_type, allocator); //
			object.AddMember("ecologyType", it->ecology_type, allocator); //
			object.AddMember("province", it->province, allocator); //
			object.AddMember("city", it->city, allocator); //
			object.AddMember("region", it->region, allocator); //
			object.AddMember("businessState", it->business_state, allocator); //
			object.AddMember("companyType", it->company_type.c_str(), allocator); //
			object.AddMember("qualification", it->qualification, allocator); //
			object.AddMember("job", it->job.c_str(), allocator); //
			object.AddMember("taxpayerId", it->taxpayer_id.c_str(), allocator); //


            // 企业客户额外信息
            stuCustExtTab stuCustExtInf;
            iRet = sdb.queryCustExtInf(it->c_id, stuCustExtInf);

            object.AddMember("industry", stuCustExtInf.industry.c_str(), allocator);                 // 所属行业
            object.AddMember("creditCode", stuCustExtInf.creditCode.c_str(), allocator);             // 统一社会信用代码
            object.AddMember("registeredAddr", stuCustExtInf.registeredAddr.c_str(), allocator);     // 注册地址
            object.AddMember("establishDate", stuCustExtInf.establishDate.c_str(), allocator);       // 成立日期



			string faceContent = "";
			if(!it->face_path.empty())
			{
				faceContent = "replaceimg->" + it->face_path + "<-replaceimg";
			}
			object.AddMember("faceUrl", it->face_path.c_str(), allocator);		//人脸图像url
			object.AddMember("faceContent", faceContent.c_str(), allocator); 	//由消费者替换为图片base64内容
			
        }
        else
        {
            object.AddMember("custId", it->cust_id, allocator);                   // 客户ID
            object.AddMember("changeTime", it->mod_time.c_str(), allocator);      // 更新时间
            object.AddMember("thirdCustId", it->thirdCustId.c_str(), allocator);  // 第三方客户id
        }
		
        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// cust_house_rel
int SendMsgToMq::PackRelationJsonMsg(stuRetMsgRoot & stuMsgRoot, vecCustHouseList & vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);

    // 添加data元素
    for (vecCustHouseList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if( (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0) )
        {
            object.AddMember("custHouseRelId", it->cust_house_rel_id, allocator); // 主键ID
            object.AddMember("organId", it->community_id, allocator);             // 项目ID
            object.AddMember("houseId", it->obj_id, allocator);                   // 房屋ID
            object.AddMember("createDate", it->crt_time.c_str(), allocator);      // 创建时间
            object.AddMember("custId", it->cust_id, allocator);                   // 客户ID
            object.AddMember("isMast", it->main_flag.c_str(), allocator);         // 主标识
            object.AddMember("parCustId", it->up_cust_id, allocator);             // 上级客户ID
            object.AddMember("custType", it->cust_type, allocator);               // 客户类型
            object.AddMember("joinDate", it->join_time.c_str(), allocator);       // 入伙时间
            object.AddMember("inDate", it->in_time.c_str(), allocator);           // 入住时间
            object.AddMember("outDate", it->out_time.c_str(), allocator);         // 搬离时间
            object.AddMember("custStatus", it->cust_status, allocator);           // 客户住房状态
            object.AddMember("custRelType", it->cust_rel_type, allocator);        //上级客户关系
			object.AddMember("objId", it->obj_id, allocator);		  				//资源id
			object.AddMember("relType", it->rel_type, allocator);        			//资源类型
			object.AddMember("resourceName", it->resource_name.c_str(), allocator);//资源名称(对象名称)
			object.AddMember("buildId", it->build_id, allocator);        			//资源类型
			object.AddMember("unitId", it->unit_id, allocator);        			//资源类型
			object.AddMember("effTime", it->eff_time.c_str(), allocator);//资源名称(对象名称)
			object.AddMember("expTime", it->exp_time.c_str(), allocator);//资源名称(对象名称)
			
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->mod_time.c_str(), allocator);  // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->crt_time.c_str(), allocator);  // 创建时间
            }


            // 查询客户表
            stuCustomerTab stuCustomerInf;
            iRet = sdb.QueryCustomerInf(it->cust_id, stuCustomerInf);
            if( iRet == 0)
            {
                object.AddMember("persionId", stuCustomerInf.person_id, allocator);                     // 自然人ID
                object.AddMember("userId", stuCustomerInf.user_id, allocator);                          // 用户ID
                object.AddMember("name", stuCustomerInf.cust_name.c_str(), allocator);                  // 客户姓名
                object.AddMember("tel1", stuCustomerInf.cust_phone.c_str(), allocator);                 // 电话1
                object.AddMember("tel2", stuCustomerInf.contact_phone.c_str(), allocator);              // 电话2
                object.AddMember("email", stuCustomerInf.email.c_str(), allocator);                     // 电子邮件
                object.AddMember("custDesc", stuCustomerInf.cust_desc.c_str(), allocator);              // 客户描述
                object.AddMember("address", stuCustomerInf.households_addr.c_str(), allocator);         // 地址
                object.AddMember("custCode", stuCustomerInf.cust_code.c_str(), allocator);              // 客户编码
                object.AddMember("sex", stuCustomerInf.sex, allocator);                                 // 性别
                object.AddMember("cardNbr", stuCustomerInf.certi_nbr.c_str(), allocator);               // 证件号码
                object.AddMember("custerclass", stuCustomerInf.cust_pub_type.c_str(), allocator);       // 客户分类
                object.AddMember("birthday", stuCustomerInf.birthday.c_str(), allocator);               // 生日
                object.AddMember("workTel", stuCustomerInf.cust_work_phone.c_str(), allocator);         // 工作电话
            }
            
        }
        else
        {
            object.AddMember("custHouseRelId", it->cust_house_rel_id, allocator); // 主键ID
            object.AddMember("changeTime", it->mod_time.c_str(), allocator);      // 更新时间
        }
        
        string thirdCustId;
        iRet = sdb.getThirdCustIdByCustId(it->cust_id, thirdCustId);
        if(SYS_ERR_SUCCESS == iRet || SYS_DB_QUERY_NOTFOUND == iRet)
        {
            object.AddMember("thirdCustId",thirdCustId.c_str(), allocator);                     // 第三方客户Id    
        }

        if(1 == it->rel_type)
        {
            string thirdResId;
            iRet = sdb.getThirdResIdByObjId(it->obj_id, thirdResId);         
            if(SYS_ERR_SUCCESS == iRet || SYS_DB_QUERY_NOTFOUND == iRet)
            {
                object.AddMember("thirdResId", thirdResId.c_str(), allocator);                  // 第三方资源Id
            }
        }
		
        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断data是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_parking_place
int SendMsgToMq::PackCarParkJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingPlaceInfList& vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    // 查询数据库

    // 添加data元素
    for (vecParkingPlaceInfList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId"           , it->community_id, allocator);                  // 项目ID
            object.AddMember("carParkingId"      , it->place_id, allocator);                      // 车场id
            object.AddMember("carParkingCode"    , it->place_code.c_str(), allocator);            // 车场编码
            object.AddMember("carParkingName"    , it->place_name.c_str(), allocator);            // 车场名称
            object.AddMember("carPositionNums"   , it->place_nums, allocator);                    // 车位数量
            object.AddMember("carParkingArea"    , it->place_area, allocator);                    // 车场面积
            object.AddMember("carParkingAddress" , it->place_addr.c_str(), allocator);            // 车场地址
            object.AddMember("carNums"           , it->permit_cards, allocator);                  // 允许办卡数
            object.AddMember("isRealCard"        , it->is_entity_card, allocator);                // 是否实物卡(1:实物卡 0：虚拟卡)
            object.AddMember("threadCarParkingId", it->thread_car_parking_id.c_str(), allocator); // 第三方车场id
            object.AddMember("status"            , it->status, allocator);                        // 状态(1-启用 0-禁用)
            object.AddMember("parkingSystemId"   , it->parking_system_id, allocator);             // 停车场设备商
            object.AddMember("parkingFlag"       , it->parking_flag, allocator);                  // 非小区车辆停车标识
            object.AddMember("commuParkingSeq"   , it->community_parking_seq, allocator);         // 项目停车场序列
            object.AddMember("chargeMethod"      , it->charge_method, allocator);                 // 充值方式
            object.AddMember("qrCodeStatus"      , it->qr_code_status, allocator);                // 二维码状态
            object.AddMember("onlineStatus"      , it->on_line_status, allocator);                // 上线状态
            object.AddMember("onekeyLockStatus"  , it->one_key_lock_status, allocator);           // 一键锁车开关
            object.AddMember("chargeStandard"    , it->charging_standard.c_str(), allocator);     // 收费标准
            object.AddMember("manager"           , it->manager_name.c_str(), allocator);          // 负责人
            object.AddMember("carParkingType"    , it->type_id, allocator);                       // 车场类型
            object.AddMember("description"       , it->description.c_str(), allocator);           // 描述
            object.AddMember("placeLongitude"    , it->place_longitude, allocator);               // 经度
            object.AddMember("placeLatitude"     , it->place_latitude, allocator);                // 纬度
            object.AddMember("acctItemTypeTd"    , it->acct_item_type_id, allocator);             // 帐目类型id
            object.AddMember("feeItemTypeId"     , it->fee_item_type_id, allocator);              // 费用科目id
            object.AddMember("expireGateValue"   , it->expire_gate_value, allocator);             // 到期提醒阀值
            object.AddMember("remindUserId1"     , it->remind_user_id1, allocator);               // 充值提醒人1
            object.AddMember("remindUserId2"     , it->remind_user_id2, allocator);               // 充值提醒人2
            object.AddMember("outParkingFlag"    , it->out_parking_flag, allocator);              // 非小区车辆停车标识
            object.AddMember("parkingPrivateKey" , it->parking_private_key.c_str(), allocator);   // 签名key
            object.AddMember("channel"           , it->channel, allocator);                       // 来源渠道
            object.AddMember("sticksUserList"    , it->sticks_user_list.c_str(), allocator);      // 异常抬竿推送人
            object.AddMember("managerId"         , it->manager_id, allocator);                    // 负责人ID
            object.AddMember("managerTel"        , it->manager_tel.c_str(), allocator);           // 负责人电话
            object.AddMember("createTime"        , it->create_time.c_str(), allocator);           // 创建时间
            object.AddMember("updateTime"        , it->update_time.c_str(), allocator);           // 更新时间
            object.AddMember("changeTime"        , it->update_time.c_str(), allocator);           // 更新时间
        }
        else
        {
            object.AddMember("carParkingId", it->place_id, allocator);				// 车场id
            object.AddMember("changeTime"  , it->update_time.c_str(), allocator);	// 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// tb_uhome_equipment_info
int SendMsgToMq::PackEquipmentJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipMentInfoList& vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
    objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();

    // 添加data元素
    for (vecEquipMentInfoList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);
				
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equid", it->equipment_id, allocator);                       // 设备ID(自动生成)
            object.AddMember("communityId", it->community_id, allocator);                 // 项目ID
            object.AddMember("euitId", it->equipment_code.c_str(), allocator);            // 设备编号
            object.AddMember("equiStatus", it->equi_status, allocator);                   // 状态
            object.AddMember("euitName", it->equipment_name.c_str(), allocator);          // 设备名称
            object.AddMember("euitTypeId", it->equipment_type_id.c_str(), allocator);     // 设备类型编号
            object.AddMember("euitTypeDes", it->equipment_type_desc.c_str(), allocator);  // 设备类型描述
            object.AddMember("euitBrand", it->equipment_brand.c_str(), allocator);        // 设备品牌
            object.AddMember("euitModel", it->equipment_model.c_str(), allocator);        // 设备型号
            object.AddMember("euitPosttion", it->equipment_posttion.c_str(), allocator);  // 设备位置
            object.AddMember("importance", it->importance, allocator);                    // 重要程度
            object.AddMember("productDate", it->product_date.c_str(), allocator);         // 生产日期
            object.AddMember("status", it->status, allocator);                            // 状态
            object.AddMember("useDate", it->use_date.c_str(), allocator);                 // 启用日期
            object.AddMember("usefulLife", it->use_fulLife, allocator);                   // 使用年限
            object.AddMember("supplier", it->supplier.c_str(), allocator);                // 供应商
            object.AddMember("serialNumber", it->serial_number.c_str(), allocator);       // 序列号
            object.AddMember("warrantyPeriod", it->warranty_period.c_str(), allocator);   // 保修过期日期
			object.AddMember("changeTime", changeTime.c_str(), allocator);				  // 更新时间
        }
        else
        {
            object.AddMember("equid", it->equipment_id, allocator); // 设备ID
            object.AddMember("changeTime", changeTime.c_str(), allocator);				  // 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }
    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// organ_com_rel
int SendMsgToMq::PackOrgComRelMsg(stuRetMsgRoot& stuMsgRoot, vecOrganComRelList& vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    // 添加data元素
    for (vecOrganComRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id,0))
        {
            continue;
        }

		stuMsgRoot.iMsgOrganId = it->organ_id;
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId", it->community_id, allocator);                      // 项目ID
            object.AddMember("virtualOrganId", it->virtua_organ_id, allocator);            // 项目所属组织机构
            object.AddMember("parOrganId", it->organ_id, allocator);                       // 父级组织机构ID
            object.AddMember("serviceId", it->community_id, allocator);                    // 管理处ID
            object.AddMember("organCommunityRelStatus", it->status, allocator);            // 组织机构项目关联关系状态状态
			
            // 查询项目信息表
            stuTbUhomeCommunityTab stuTbUhomeCommunityInf;
            iRet = sdb.QueryTbUhomeCommunity(it->community_id, stuTbUhomeCommunityInf);
            if (iRet == 0)
            {
                object.AddMember("organName", stuTbUhomeCommunityInf.name.c_str(), allocator);                    // 项目名称
                object.AddMember("organPy", stuTbUhomeCommunityInf.py_sname.c_str(), allocator);                  // 项目拼音名称
                object.AddMember("organAddress", stuTbUhomeCommunityInf.address.c_str(), allocator);              // 地址
                object.AddMember("startBuildDate", stuTbUhomeCommunityInf.build_time.c_str(), allocator);         // 开始创建时间
                object.AddMember("completeDate", stuTbUhomeCommunityInf.take_over_begin_time.c_str(), allocator); // 竣工时间
                object.AddMember("checkInDate", stuTbUhomeCommunityInf.first_join_date.c_str(), allocator);       // 入伙时间
                object.AddMember("totalArea", stuTbUhomeCommunityInf.total_area.c_str(), allocator);              // 占地总面积
                object.AddMember("buildArea", stuTbUhomeCommunityInf.build_area.c_str(), allocator);              // 建筑总面积
                object.AddMember("description", stuTbUhomeCommunityInf.description.c_str(), allocator);           // 描述
                object.AddMember("organCode", stuTbUhomeCommunityInf.community_type.c_str(), allocator);          // 项目业态编码
                object.AddMember("chargeType", stuTbUhomeCommunityInf.charge_type, allocator);                    // 收费方式
                object.AddMember("organRegion", stuTbUhomeCommunityInf.region, allocator);                        // 机构所属地区
                object.AddMember("organStatus", stuTbUhomeCommunityInf.status, allocator);                        // 状态
                
                if(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
                {
                    object.AddMember("changeTime", stuTbUhomeCommunityInf.create_time.c_str(), allocator);        // 创建时间
                }
                else
                {
                    object.AddMember("changeTime", stuTbUhomeCommunityInf.update_time.c_str(), allocator);        // 更新时间
                }

				std::vector<long> idList;
				std::map<long,string> mThird;
				string strThirdVirtualOrganId = "";
				string strThirdParOrganId = "";

				idList.push_back(it->virtua_organ_id);
				idList.push_back(it->organ_id);
				
				iRet = sdb.QueryOrganThirdIdMap(idList,mThird);
				if(iRet == 0)
				{
					std::map<long,string>::iterator iter1 = mThird.find(it->virtua_organ_id);
					if(iter1 != mThird.end())
					{
						strThirdVirtualOrganId = iter1->second;
					}

					std::map<long,string>::iterator iter2 = mThird.find(it->organ_id);
					if(iter2 != mThird.end())
					{
						strThirdParOrganId = iter2->second;
					}
				}
				
                object.AddMember("customAreaId", stuTbUhomeCommunityInf.custom_area_id, allocator);               // 第三方自定义区域id
                object.AddMember("thirdCommunityId", stuTbUhomeCommunityInf.thirdCommunityId.c_str(), allocator); // 第三方项目id
				object.AddMember("thirdVirtualOrganId", strThirdVirtualOrganId.c_str(), allocator); //项目所属组织机构的第三方id
				object.AddMember("thirdParOrganId", strThirdParOrganId.c_str(), allocator);   		//组织机构父id的第三方id	
				
                object.AddMember("province", stuTbUhomeCommunityInf.province, allocator);                         // 省
                object.AddMember("city", stuTbUhomeCommunityInf.city, allocator);                                 // 市
                object.AddMember("street", stuTbUhomeCommunityInf.street, allocator);                             // 街道
            }
        }
        else
        {
            object.AddMember("organId", it->community_id, allocator);                      // 项目ID
            object.AddMember("virtualOrganId", it->virtua_organ_id, allocator);            // 项目所属组织机构
            stuTbUhomeCommunityTab stuTbUhomeCommunityInf;
            iRet = sdb.QueryTbUhomeCommunity(it->community_id, stuTbUhomeCommunityInf);
            if(0 == iRet)
            {
                object.AddMember("thirdCommunityId", stuTbUhomeCommunityInf.thirdCommunityId.c_str(), allocator);   // 第三方项目id
                object.AddMember("changeTime", stuTbUhomeCommunityInf.update_time.c_str(), allocator);        		// 更新时间
            }

			std::vector<long> idList;
			std::map<long,string> mThird;
			string strThirdVirtualOrganId = "";
			string strThirdParOrganId = "";

			idList.push_back(it->virtua_organ_id);
			idList.push_back(it->organ_id);
			
			iRet = sdb.QueryOrganThirdIdMap(idList,mThird);
			if(iRet == 0)
			{
				std::map<long,string>::iterator iter1 = mThird.find(it->virtua_organ_id);
				if(iter1 != mThird.end())
				{
					strThirdVirtualOrganId = iter1->second;
				}

				std::map<long,string>::iterator iter2 = mThird.find(it->organ_id);
				if(iter2 != mThird.end())
				{
					strThirdParOrganId = iter2->second;
				}
			}

			object.AddMember("thirdVirtualOrganId", strThirdVirtualOrganId.c_str(), allocator); //项目所属组织机构的第三方id
			object.AddMember("thirdParOrganId", strThirdParOrganId.c_str(), allocator);   		//组织机构父id的第三方id	
			
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }
    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 22-自定义区域Json报文
int SendMsgToMq::PackCustAreaRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecOrganAreaRelList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();

    // 添加data元素
    for (vecOrganAreaRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id,0))
        {
            continue;
        }

		stuMsgRoot.iMsgOrganId = it->organ_id;
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId", it->organ_id, allocator);              // 组织机构ID
            object.AddMember("customAreaId", it->custom_area_id, allocator);   // 自定义区域ID
            object.AddMember("areaName", it->name.c_str(), allocator);         // 区域名称
            object.AddMember("status", it->status, allocator);                 // 状态
            object.AddMember("changeTime", changeTime.c_str(), allocator);	   // 更新时间
        }
        else
        {
            object.AddMember("customAreaId", it->custom_area_id, allocator);   // 自定义区域ID
            object.AddMember("organId", it->organ_id, allocator);              // 组织机构ID
            object.AddMember("changeTime", changeTime.c_str(), allocator);	   // 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 23-车位 tb_uhome_parking
int SendMsgToMq::PackCarPlaceJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingTabList &vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    // 查询数据库

    // 添加data元素
    for (vecParkingTabList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("parkingId"     , it->parking_id, allocator);                   // 车位ID
            object.AddMember("communityId"   , it->community_id, allocator);                 // 项目小区ID
            object.AddMember("parkingAreaId" , it->parking_area_id, allocator);              // 车场区域ID
            object.AddMember("placeId"       , it->place_id, allocator);                     // 车场ID
            object.AddMember("parkingName"   , it->name.c_str(), allocator);                 // 车位名称
            object.AddMember("parkingCode"   , it->code.c_str(), allocator);                 // 车位编号
            object.AddMember("effDate"       , it->eff_date.c_str(), allocator);             // 使用时间
            object.AddMember("expDate"       , it->exp_date.c_str(), allocator);             // 失效时间
            object.AddMember("objType"       , it->obj_type, allocator);                     // 失效时间
            object.AddMember("objStatus"     , it->obj_status, allocator);                   // 失效时间
            object.AddMember("status"        , it->status, allocator);                       // 状态
            object.AddMember("description"   , it->description.c_str(), allocator);          // 描述
            object.AddMember("parkingType"   , it->parking_type, allocator);                 // 车位类别
            object.AddMember("useArea"       , it->use_area, allocator);                     // 使用面积
            object.AddMember("shareArea"     , it->share_area, allocator);                   // 公摊面积
            object.AddMember("propertyArea"  , it->property_area, allocator);                // 产权面积
            object.AddMember("thirdParkingId", it->thread_parking_id.c_str(), allocator);    // 第三方车位ID
            object.AddMember("createTime"    , it->create_time.c_str(), allocator);          // 创建时间
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0)
            {
                object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->create_time.c_str(), allocator); // 创建时间
            }
            // 根据车位id获取客户id
            long iCustId = 0;
            iRet = sdb.QueryCustIdByParkingId(it->parking_id, iCustId);
            if (iRet == 0)
            {
                object.AddMember("custId", iCustId, allocator); // 客户ID
            }
            else
            {
                object.AddMember("custId", "", allocator);      // 客户ID
            }
        }
        else
        {
            object.AddMember("parkingId"     , it->parking_id, allocator);                // 车位ID
            object.AddMember("communityId"   , it->community_id, allocator);              // 项目小区ID
            object.AddMember("thirdParkingId", it->thread_parking_id.c_str(), allocator); // 第三方车位ID
            object.AddMember("changeTime"	 , it->update_time.c_str(), allocator);		  // 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

//24 客户房屋车位关系Json报文 cust_house_parking_rel
int SendMsgToMq::PackCustCarRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecCustCarRelList &vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();

    // 添加data元素
    for (vecCustCarRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 查询客户房屋关系表获取小区id和客户id
        stuCustHouseRelTab stuCustHouseRelInf;
        iRet = sdb.QueryCustHouseRel(it->cust_house_rel_id, stuCustHouseRelInf);
        if (iRet< 0)
        {
            LOG_DEBUG("QueryCustHouseRel error, continue...");
            continue;
        }

        // 根据小区id过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, stuCustHouseRelInf.community_id))
        {
            LOG_DEBUG("[%d] not in vecCommunityIdList, continue...", stuCustHouseRelInf.community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(stuCustHouseRelInf.community_id, stuMsgRoot.iMsgOrganId);
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("custParkingRelId", it->cust_house_parking_rel_id, allocator); // 客户房屋车位关系id
            object.AddMember("custId", stuCustHouseRelInf.cust_id, allocator);              // 客户id
            object.AddMember("communityId", stuCustHouseRelInf.community_id, allocator);    // 小区id
            object.AddMember("effDate", it->eff_date.c_str(), allocator);                   // 使用时间
            object.AddMember("expDate", it->exp_date.c_str(), allocator);                   // 注销时间
            object.AddMember("userId", it->user_id, allocator);                             // 经办人
            object.AddMember("status", it->status.c_str(), allocator);                      // 状态
            object.AddMember("parkingId", it->parking_id, allocator);                       // 车位id
            object.AddMember("changeTime", changeTime.c_str(), allocator);					// 更新时间
        }
        else
        {
            object.AddMember("custParkingRelId", it->cust_house_parking_rel_id, allocator);   // 客户房屋车位关系id
            object.AddMember("communityId", stuCustHouseRelInf.community_id, allocator);      // 小区id
            object.AddMember("changeTime", changeTime.c_str(), allocator);					  // 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

//25 职位信息表 jobtitle
int SendMsgToMq::PackJobTitleJsonMsg(stuRetMsgRoot& stuMsgRoot, vecJobTitleList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    // 添加根节点
    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
	
    // 添加data元素
    for (vecJobTitleList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        // 过滤数据
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id,0))
        {
            continue;
        }
		
		stuMsgRoot.iMsgOrganId = it->organ_id;
		
        // 组装data节点数据
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("jobId", it->jobid, allocator);              // 职位ID
            object.AddMember("jobName", it->jobname.c_str(), allocator);  // 职位名称
            object.AddMember("jobCode", it->jobcode.c_str(), allocator);  // 职位编码
            object.AddMember("status", it->status, allocator);            // 状态
            object.AddMember("changeTime", changeTime.c_str(), allocator);	// 更新时间
        }
        else
        {
            object.AddMember("jobId", it->jobid, allocator);       // 职位ID
            object.AddMember("changeTime", changeTime.c_str(), allocator);	// 更新时间
        }

        // 增加到数组节点中
        array.PushBack(object, allocator);
    }
    // 判断数组节点是否为空
    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    // 添加data节点
    root.AddMember("data", array, allocator);

    // 获取json字符串
    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 27-道闸信息 parking_equipment
int SendMsgToMq::PackParkingEquipJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingEquipmentList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
    
    for (vecParkingEquipmentList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("[%ld] not in vecCommunityIdList, continue...", it->community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("parkingEquipId"   , it->parking_equip_id, allocator);                 // 主键
            object.AddMember("communityId"      , it->community_id, allocator);                     // 项目id
            object.AddMember("placeId"          , it->place_id, allocator);                         // 车场id
            object.AddMember("parkingAreaId"    , it->parking_area_id, allocator);                  // 区域id
            object.AddMember("doorId"           , it->door_id, allocator);                          // 出入口id
            object.AddMember("laneId"           , it->lane_id, allocator);                          // 车道id
            object.AddMember("equipmentCode"    , it->equipment_no.c_str(), allocator);             // 设备编号
            object.AddMember("equipmentName"    , it->equipment_name.c_str(), allocator);           // 设备名称
            object.AddMember("equipmentType"    , it->equipment_type.c_str(), allocator);           // 设备类型
            object.AddMember("equipmentTypeName", it->equipment_type_name.c_str(), allocator);      // 设备类型名称
            object.AddMember("equipmentModel"   , it->equipment_model.c_str(), allocator);          // 设备型号
            object.AddMember("manuFacturer"     , it->manufacturer.c_str(), allocator);             // 设备厂商
            object.AddMember("equipmentStatus"  , it->equipment_status.c_str(), allocator);         // 设备状态
            object.AddMember("thirdParkingEquip", it->third_parking_equip_id.c_str(), allocator);   // 第三方设备id
            object.AddMember("channel"          , it->channel, allocator);                          // 第三方设备渠道
            object.AddMember("operatorId"       , it->operator_id, allocator);                      // 录入员工
            object.AddMember("createTime"       , it->create_time.c_str(), allocator);              // 创建时间
            object.AddMember("updateTime"       , it->update_time.c_str(), allocator);              // 更新时间
            object.AddMember("status"           , it->status, allocator);                           // 状态
            object.AddMember("description"      , it->description.c_str(), allocator);              // 描述

			if(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
			{
				object.AddMember("changeTime", it->create_time.c_str(), allocator);					// 更新时间
			}
			else
			{
				object.AddMember("changeTime", it->update_time.c_str(), allocator);					// 更新时间
			}
        }
        else
        {
            object.AddMember("parkingEquipId", it->parking_equip_id, allocator);   // 主键id
            object.AddMember("communityId"   , it->community_id, allocator);       // 项目id
            object.AddMember("changeTime"	 , it->update_time.c_str(), allocator);// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 28-道闸与月卡授权 parking_equip_auth
int SendMsgToMq::PackParkingEquipAuthJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingEquipAuthList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
    
    for (vecParkingEquipAuthList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipAuthId"   , it->equip_auth_id, allocator);       // 主键
            object.AddMember("communityId"   , it->community_id, allocator);        // 项目id
            object.AddMember("laneId"        , it->lane_id, allocator);             // 车道id
            object.AddMember("relId"         , it->rel_id, allocator);              // 关系id
            object.AddMember("operatorId"    , it->operator_id, allocator);         // 录入员工
            object.AddMember("effDate"       , it->eff_date.c_str(), allocator);    // 生效时间
            object.AddMember("expDate"       , it->exp_date.c_str(), allocator);    // 失效时间
            object.AddMember("status"        , it->status, allocator);              // 状态
            object.AddMember("createTime"    , it->create_time.c_str(), allocator); // 创建时间
            object.AddMember("updateTime"    , it->update_time.c_str(), allocator); // 更新时间

			if(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
			{
				object.AddMember("changeTime", it->create_time.c_str(), allocator);	// 更新时间
			}
			else
			{
				object.AddMember("changeTime", it->update_time.c_str(), allocator);	// 更新时间
			}
			
        }
        else
        {
            object.AddMember("equipAuthId", it->equip_auth_id, allocator);   // 主键id
            object.AddMember("communityId", it->community_id, allocator);    // 项目id
            object.AddMember("changeTime", it->update_time.c_str(), allocator);	// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 29-业主停车卡关系 bill_owner_parking_card_rel
int SendMsgToMq::PackBillOwnerParkingCardRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillOwnerParkingCardRelList &vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecBillOwnerParkingCardRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        stuParkingPlaceInfoTab stuParkingPlaceInf;
        iRet = sdb.QueryParkingPlace(it->place_id, stuParkingPlaceInf);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("QueryParkingPlace error, place_id [%d], continue...", it->place_id);
            continue;
        }

        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, stuParkingPlaceInf.community_id))
        {
            LOG_DEBUG("[%ld] not in vecCommunityIdList, continue...", stuParkingPlaceInf.community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(stuParkingPlaceInf.community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("relId"        , it->rel_id, allocator);               // 关系id
            object.AddMember("cardId"       , it->card_id, allocator);              // 卡id
            object.AddMember("carParkingId" , it->place_id, allocator);             // 车场id(美的要求修改为carParkingId)
            object.AddMember("parkingAreaId", it->parking_area_id, allocator);      // 车场区域id
            object.AddMember("carId"        , it->car_id, allocator);               // 车辆id
            object.AddMember("status"       , it->status, allocator);               // 状态
            object.AddMember("createDate"   , it->create_date.c_str(), allocator);  // 创建时间
            object.AddMember("updateDate"   , it->update_date.c_str(), allocator);  // 更新时间
            object.AddMember("communityId"  , it->community_id, allocator);        // 项目ID
            object.AddMember("changeTime"	, changeTime.c_str(), allocator);		// 更新时间
        }
        else
        {
            object.AddMember("relId", it->rel_id, allocator);        // 关系id
            object.AddMember("carParkingId", it->place_id, allocator);    // 车场id
            object.AddMember("changeTime", changeTime.c_str(), allocator);// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 30-月卡定义信息 bill_parking_card_def
int SendMsgToMq::PackBillParkingCardDefJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillParkingCardDefList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
    
    for (vecBillParkingCardDefList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("[%ld] not in vecCommunityIdList, continue...", it->community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("cardTypeId"       , it->card_type_id, allocator);           // 卡类型id
            object.AddMember("organId"          , it->organ_id, allocator);               // 组织机构id
            object.AddMember("communityId"      , it->community_id, allocator);           // 项目id
            object.AddMember("cardName"         , it->card_name.c_str(), allocator);      // 卡名称
            object.AddMember("cardTypeCode"     , it->card_type_code.c_str(), allocator); // 卡类型
            object.AddMember("cardEffictiveType", it->card_effictive_type, allocator);    // 卡生效类型1：按自然月开卡 2：按非自然月开卡
            object.AddMember("cycle"            , it->cycle, allocator);                  // 周期
            object.AddMember("unitName"         , it->unit_name.c_str(), allocator);      // 单位名称：元/月
            object.AddMember("chargeStatus"     , it->charge_status, allocator);          // 缴费状态
            object.AddMember("costing"          , it->costing.c_str(), allocator);        // 卡成本费用
            object.AddMember("createTime"       , it->create_time.c_str(), allocator);    // 创建时间
            object.AddMember("status"           , it->status, allocator);                 // 状态
            object.AddMember("effDate"          , it->eff_date.c_str(), allocator);        // 生效时间
            object.AddMember("expDate"          , it->exp_date.c_str(), allocator);        // 失效时间
            object.AddMember("parkingType"      , it->parking_type, allocator);            // 车位类型
            object.AddMember("placeId"          , it->place_id, allocator);                 // 车场ID

			if(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
			{
				object.AddMember("changeTime", it->create_time.c_str(), allocator);// 更新时间
			}
			else
			{
				object.AddMember("changeTime", it->update_time.c_str(), allocator);// 更新时间
			}
        }
        else
        {
            object.AddMember("cardTypeId", it->card_type_id, allocator);   // 卡类型id
            object.AddMember("communityId", it->community_id, allocator);  // 项目id
            object.AddMember("changeTime", it->update_time.c_str(), allocator);// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 31-设备类型信息 tb_uhome_equipment
int SendMsgToMq::PackTbUhomeEquipmentJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecTbUhomeEquipmentList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipmentId", it->equipment_id, allocator);             // 设备类型id
            object.AddMember("equipmentName", it->equipment_name.c_str(), allocator); // 设备类型名称
            object.AddMember("equipmentType", it->equipment_type.c_str(), allocator); // 设备分类
            object.AddMember("equipmentCode", it->equipment_code.c_str(), allocator); // 设备编码
            object.AddMember("upEquipentId", it->up_equipment_id, allocator);         // 父设备id
            object.AddMember("changeTime", changeTime.c_str(), allocator);			  // 更新时间
        }
        else
        {
            object.AddMember("equipmentId", it->equipment_id, allocator);   // 设备类型id
            object.AddMember("changeTime", changeTime.c_str(), allocator);	// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 32-设备属性 tb_uhome_equipment_attr
int SendMsgToMq::PackTbUhomeEquipmentAttrJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentAttrList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecTbUhomeEquipmentAttrList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipmentAttrId"  , it->equipment_attr_id, allocator);           // 设备属性id
            object.AddMember("equipmentAttrName", it->equipment_attr_name.c_str(), allocator); // 设备属性名称
            object.AddMember("equipmentAttrType", it->equipment_attr_type, allocator);         // 设备属性类型
            object.AddMember("equipmentAttrCode", it->equipment_attr_code.c_str(), allocator); // 设备属性编码
            object.AddMember("changeTime", changeTime.c_str(), allocator);			  		   // 更新时间
        }
        else
        {
            object.AddMember("equipmentAttrId", it->equipment_attr_id, allocator);   // 设备属性id
            object.AddMember("changeTime", changeTime.c_str(), allocator);			 // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 33-设备属性值 tb_uhome_equipment_attr_val
int SendMsgToMq::PackTbUhomeEquipmentAttrValJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentAttrValList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecTbUhomeEquipmentAttrValList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipmentAttrValId", it->equipment_attr_val_id, allocator);             // 设备属性值id
            object.AddMember("equipmentAttrValue", it->equipment_attr_value.c_str(), allocator);      // 设备属性值
            object.AddMember("equipmentAttrValCode", it->equipment_attr_val_code.c_str(), allocator); // 设备属性值编码
            object.AddMember("changeTime", changeTime.c_str(), allocator);			  		   		  // 更新时间
        }
        else
        {
            object.AddMember("equipmentAttrValId", it->equipment_attr_val_id, allocator);   // 设备属性值id
            object.AddMember("changeTime", changeTime.c_str(), allocator);			  		// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 34-设备实例信息 tb_uhome_equipment_inst
int SendMsgToMq::PackTbUhomeEquipmentInstJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentInstList &vecList, string& retJsonMsg)
{
	Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
	servicedb sdb(DB_NUM0, false);
	std::string strThirdCommunityId;
	for (vecTbUhomeEquipmentInstList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id,0))
        {
            LOG_DEBUG("[%ld] not in vecOrganIdList, continue...", it->organ_id);
            continue;
        }

		stuMsgRoot.iMsgOrganId = it->organ_id;
		
        Value object(kObjectType);
		strThirdCommunityId.clear();
		if(0 != sdb.QueryThirdCommunityId(it->community_id, strThirdCommunityId))
		{
			LOG_ERROR("QueryThirdCommunityId error");
			return SYS_DB_QUERY_FAILED;
		}
		object.AddMember("eCommunityId", strThirdCommunityId.c_str(), allocator);        // 第三方项目id

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipmentId", it->equipment_id, allocator);                           // 设备类型id
            object.AddMember("equipmentInstId", it->equipment_inst_id, allocator);                  // 设备实例id
            object.AddMember("equipmentInstType", it->equipment_inst_type.c_str(), allocator);      // 设备实例类型
            object.AddMember("equipmentInstCode", it->equipment_inst_code.c_str(), allocator);      // 设备实例编码
            object.AddMember("equipmentInstName", it->equipment_inst_name.c_str(), allocator);      // 设备实例名称
            object.AddMember("organId", it->organ_id, allocator);                                   // 组织机构id
            object.AddMember("equipmentInstBrand", it->equipment_inst_brand.c_str(), allocator);    // 设备品牌
            object.AddMember("equipmentInstSizeL", it->equipment_inst_size_l.c_str(), allocator);   // 设备尺寸长
            object.AddMember("equipmentInstSizeW", it->equipment_inst_size_w.c_str(), allocator);   // 设备尺寸宽
            object.AddMember("equipmentInstSizeH", it->equipment_inst_size_h.c_str(), allocator);   // 设备尺寸高
            object.AddMember("equipmentInstModel", it->equipment_inst_model.c_str(), allocator);    // 设备型号
            object.AddMember("equipmentStatus", it->equipment_inst_status, allocator);              // 设备状态
            object.AddMember("upEquipmentInstId", it->up_equipment_inst_id, allocator);             // 上级设备实例id
            object.AddMember("equipmentInstPrice", it->equipment_inst_price.c_str(), allocator);    // 设备价格
            object.AddMember("equipmenCount", it->equipment_count, allocator);                      // 设备数量
            object.AddMember("houseId", it->house_id, allocator);                                   // 房间id
            object.AddMember("position", it->position.c_str(), allocator);                          // 设备详细位置
            object.AddMember("imgPath", it->img_path.c_str(), allocator);                           // 设备图片路径
            object.AddMember("checkType", it->check_type.c_str(), allocator);                       // 签到方式
            object.AddMember("expDate", it->exp_date.c_str(), allocator);                           // 设备报废日期
            object.AddMember("maxVal", it->max_val.c_str(), allocator);                             // 仪表回程读数
            object.AddMember("operatUserId", it->operat_user_id, allocator);                        // 设备负责人
            object.AddMember("manageUserId", it->manage_user_id, allocator);                        // 设备管理人
            object.AddMember("communityId", it->community_id, allocator);                           // 小区ID
            object.AddMember("changeTime", changeTime.c_str(), allocator);			  		   		// 更新时间

			std::string strEquipmentSupplierName;
			if(SYS_ERR_SUCCESS != sdb.getEquipmentSupplierNameById(::atol(it->equipment_supplier_id.c_str()), strEquipmentSupplierName))
			{
				LOG_ERROR("getEquipmentSupplierNameById error");
				return SYS_DB_QUERY_FAILED;
			}
			object.AddMember("equipmentSupplierName", strEquipmentSupplierName.c_str(), allocator);   	// 供应商id
			object.AddMember("equipmentSupplierId", it->equipment_supplier_id.c_str(), allocator);   	// 供应商id
			object.AddMember("equipmentSupplierCon", it->equipment_supplier_con.c_str(), allocator);   	// 供应商联系人
			object.AddMember("equipmentSupplierPhone", it->equipment_supplier_phone.c_str(), allocator);   	// 供应商电话
			object.AddMember("factoryDate", it->factory_date.c_str(), allocator);   	// 出厂日期
			object.AddMember("installDate", it->install_date.c_str(), allocator);   	// 安装日期
			object.AddMember("equipmentAreaId", it->equipment_area_id.c_str(), allocator);   	// 设备区域id
			object.AddMember("equipmentAreaName", it->equipment_area_name.c_str(), allocator);   	// 设备区域id
			object.AddMember("deviceId", it->device_id.c_str(), allocator);   	// 外部设备ID
			object.AddMember("vendor", it->vendor.c_str(), allocator);   	// 设备采集供应商
			object.AddMember("operatUserName", it->operat_user_name.c_str(), allocator);   	// 设备负责人名称
			object.AddMember("manageUserName", it->manage_user_name.c_str(), allocator);   	// 设备管理人名称
        }
        else
        {
            object.AddMember("equipmentInstId", it->equipment_inst_id, allocator);   // 设备实例id
            object.AddMember("organId", it->organ_id, allocator);                    // 组织机构id
            object.AddMember("communityId", it->community_id, allocator);            // 小区ID
            object.AddMember("changeTime", changeTime.c_str(), allocator);			 // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
		LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 35-设备实例属性 tb_uhome_equipment_inst_attr
int SendMsgToMq::PackTbUhomeEquipmentInstAttrJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentInstAttrList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
	for (vecTbUhomeEquipmentInstAttrList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id,0))
        {
            LOG_DEBUG("[%ld] not in vecOrganIdList, continue...", it->organ_id);
            continue;
        }

		stuMsgRoot.iMsgOrganId = it->organ_id;
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipmentInstAttrId", it->equipment_inst_attr_id, allocator);       // 设备实例属性id
            object.AddMember("equipmentInstId"    , it->equipment_inst_id, allocator);            // 设备实例id
            object.AddMember("equipmentAttId"     , it->equipment_attr_id, allocator);            // 设备属性id
            object.AddMember("equipmentAttrValue" , it->equipment_attr_value.c_str(), allocator); // 设备属性值
            object.AddMember("changeTime"		  , changeTime.c_str(), allocator);				  // 更新时间
        }
        else
        {
            object.AddMember("equipmentInstAttrId", it->equipment_inst_attr_id, allocator);      // 设备实例属性id
            object.AddMember("changeTime"		  , changeTime.c_str(), allocator);			 	 // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 36-设备实例关系信息 equipment_inst_rel
int SendMsgToMq::PackEquipmentInstRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentInstRelList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	for (vecEquipmentInstRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id,0))
        {
            LOG_DEBUG("[%ld] not in vecOrganIdList, continue...", it->organ_id);
            continue;
        }

		stuMsgRoot.iMsgOrganId = it->organ_id;
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipmentInstRelId", it->equipment_inst_rel_id, allocator); // 设备实例关系id
            object.AddMember("equipmentInstId"   , it->equipment_inst_a_id, allocator);   // 设备实例A
            object.AddMember("equipmentInstIdB"  , it->equipment_inst_z_id, allocator);   // 设备实例B
            object.AddMember("relType"           , it->rel_type, allocator);              // 设备实例关系
            object.AddMember("status"            , it->status.c_str(), allocator);        // 状态
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
            {
                object.AddMember("changeTime", it->crt_time.c_str(), allocator);          // 创建时间
            }
            else
            {
                object.AddMember("changeTime", it->mod_time.c_str(), allocator);          // 更新时间
            }
        }
        else
        {
            object.AddMember("equipmentInstRelId", it->equipment_inst_rel_id, allocator); // 设备实例关系id
            object.AddMember("changeTime"		 , it->mod_time.c_str(), allocator);	  // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 37-门禁 tb_uhome_door
int SendMsgToMq::PackTbUhomeDoorJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeDoorList &vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
    
    for (vecTbUhomeDoorList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("[%ld] not in vecCommunityIdList, continue...", it->community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("communityId", it->community_id, allocator);         // 项目id
            object.AddMember("doorId"     , it->door_id, allocator);              // 门禁id
            object.AddMember("buildId"    , it->build_id, allocator);             // 楼栋id
            object.AddMember("name"       , it->name.c_str(), allocator);         // 名称
            object.AddMember("unitName"   , it->unit_name.c_str(), allocator);    // 单元名称
            object.AddMember("doorType"   , it->door_type, allocator);            // 门类型
            object.AddMember("flag"       , it->flag, allocator);                 // 门禁标志,　0表示公共门禁(全小区可用),1表示私有门禁与楼栋相关的房屋才可用
            object.AddMember("deviceType" , it->devicetype.c_str(), allocator);   // 设备厂商
            object.AddMember("SSID"       , it->ssid.c_str(), allocator);         // 设备ssid
            object.AddMember("deviceId"   , it->deviceid.c_str(), allocator);     // 设备id
            object.AddMember("deviceCode" , "", allocator);                       // 设备编码
            object.AddMember("Status"     , it->status, allocator);               // 状态
            object.AddMember("doorIdStr"  , it->door_id_str.c_str(), allocator);    // 门禁标签
            if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
            {
                object.AddMember("changeTime", it->create_time.c_str(), allocator); // 更新时间
            }
            else
            {
                object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
            }
            // 获取单元id
            long iUnitId = 0;
            iRet = sdb.QueryUnitIdByBuildIdName(it->build_id, it->unit_name, iUnitId);
            if (iRet == 0)
            {
                object.AddMember("unitId", iUnitId, allocator); // 单元ID
            }
            else
            {
                object.AddMember("unitId", 0, allocator);       // 单元ID
            }
        }
        else
        {
            object.AddMember("doorId", it->door_id, allocator);           // 门禁id
            object.AddMember("communityId", it->community_id, allocator); // 小区id
            object.AddMember("changeTime", it->update_time.c_str(), allocator); // 更新时间
        }
		
        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 38-门禁授权 tb_uhome_user_access
int SendMsgToMq::PackTbUhomeUserAccessJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeUserAccessList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
   //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime(); 
    for (vecTbUhomeUserAccessList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("[%ld] not in vecCommunityIdList, continue...", it->community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
	
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("communityId", it->community_id, allocator);       // 项目id
            object.AddMember("doorId"     , it->door_id, allocator);            // 门禁id
            object.AddMember("accessId"  , it->access_id, allocator);           // 授权id
            object.AddMember("userId"     , it->user_id, allocator);            // 用户id
            object.AddMember("uerType"    , it->user_type, allocator);          // 用户类型
            object.AddMember("startTime"  , it->start_time.c_str(), allocator); // 开始时间
            object.AddMember("endTime"    , it->end_time.c_str(), allocator);   // 结束时间
            object.AddMember("buildId"    , it->build_id, allocator);           // 楼栋id
            object.AddMember("Status"     , it->status, allocator);             // 状态
            object.AddMember("changeTime" , changeTime.c_str(), allocator);		// 更新时间
        }
        else
        {
            object.AddMember("accessId", it->access_id, allocator);       // 授权id
            object.AddMember("communityId", it->community_id, allocator); // 小区id
            object.AddMember("changeTime", changeTime.c_str(), allocator);// 更新时间
        }
		
        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 39-管家与区域关系 tb_uhome_user_area_rel
int SendMsgToMq::PackTbUhomeUserAreaRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeUserAreaRelList &vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();	
    for (vecTbUhomeUserAreaRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        stuTbUhomeAreaTab stuAreaInf;
        iRet = sdb.QueryTbUhomeArea(it->area_id, stuAreaInf);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("QueryTbUhomeArea area_id=[%ld] not found", it->area_id);
            continue;
        }
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, stuAreaInf.community_id))
        {
            LOG_DEBUG("[%ld] not in vecOrganIdList, continue...", stuAreaInf.community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(stuAreaInf.community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        // 应美的需求，删除类型也给全字段 @20180307
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_DEL) == 0) )
        {
            object.AddMember("relId", it->rel_id, allocator);                    // 关系id
            object.AddMember("userId", it->user_id, allocator);                  // 用户id
            object.AddMember("areaId", it->area_id, allocator);                  // 区域id
            object.AddMember("communityId", stuAreaInf.community_id, allocator); // 小区id
            object.AddMember("createTime", it->created_at.c_str(), allocator);   // 创建时间
            object.AddMember("changeTime", changeTime.c_str(), allocator);		 // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 40-车辆信息 tb_uhome_car_info
int SendMsgToMq::PackTbUhomeCarInfoJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeCarInfoList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
    
	//获取当前系统时间
	string curTime = publicFuc::getCurrentTime();
    for (vecTbUhomeCarInfoList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("[%ld] not in vecCommunityIdList, continue...", it->community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("carId"         , it->car_id, allocator);                   // 车辆id
            object.AddMember("communityId"   , it->community_id, allocator);             // 小区id
            object.AddMember("houseId"       , it->house_id, allocator);                 // 房屋id
            object.AddMember("userName"      , it->user_name.c_str(), allocator);        // 车主
            object.AddMember("roomNo"        , it->room_no.c_str(), allocator);          // 房号
            object.AddMember("carSelectFlag" , it->car_select_flag, allocator);          // 是否选择已有车辆
            object.AddMember("carNo"         , it->car_no.c_str(), allocator);           // 车牌号
            object.AddMember("carColour"     , it->car_colour.c_str(), allocator);       // 车辆颜色
            object.AddMember("carBrand"      , it->car_brand.c_str(), allocator);        // 车辆品牌
            object.AddMember("telNo"         , it->tel_no.c_str(), allocator);           // 联系电话
            object.AddMember("effDate"       , it->eff_date.c_str(), allocator);         // 使用时间
            object.AddMember("expDate"       , it->exp_date.c_str(), allocator);         // 失效时间
            object.AddMember("status"        , it->status, allocator);                   // 状态
            object.AddMember("carUserId"     , it->car_user_id, allocator);              // 客户id
            object.AddMember("isOwner"       , it->is_owner, allocator);                 // 是否业主：1-业主 2-非业主
            object.AddMember("buildId"       , it->build_id, allocator);                 // 楼栋id
            object.AddMember("unitId"        , it->unit_id, allocator);                  // 单元id
            object.AddMember("lockStatus"    , it->lock_status, allocator);              // 锁车状态
            object.AddMember("blackFlag"     , it->black_flag, allocator);               // 是否黑名单
            object.AddMember("blackReason"   , it->black_reason.c_str(), allocator);     // 黑名单原因
            object.AddMember("blackStartTime", it->black_start_time.c_str(), allocator); // 黑名单开始时间
            object.AddMember("blackEndTime"  , it->black_end_time.c_str(), allocator);   // 黑名单截至时间
            object.AddMember("carType"       , it->car_type, allocator);                   // 车辆类型
            object.AddMember("carNoColour"   , it->car_no_colour.c_str(), allocator);      // 车牌颜色
            object.AddMember("CreateTime"    , it->create_date.c_str(), allocator);        // 创建时间
            object.AddMember("UpdateTime"    , curTime.c_str(), allocator);                // 更新时间
            object.AddMember("identityCardUpside"  , it->identity_card_upside.c_str(), allocator);      
            object.AddMember("identityCardBackside"  , it->identity_card_backside.c_str(), allocator);     
            object.AddMember("drivingLicenseUpside"  , it->driving_license_upside.c_str(), allocator);      
            object.AddMember("drivingLicenseBaclkside"  , it->driving_license_baclkside.c_str(), allocator);
			object.AddMember("changeTime", curTime.c_str(), allocator);						// 更新时间
        }
        else
        {
            object.AddMember("carId", it->car_id, allocator);             // 车辆id
            object.AddMember("communityId", it->community_id, allocator); // 小区id
            object.AddMember("changeTime", curTime.c_str(), allocator);	  // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 41-客户与电梯门禁关系
// 42-员工与电梯关系
// 43-员工与门禁关系

// 44-车场区域 tb_uhome_place_area
int SendMsgToMq::PackTbUhomePlaceAreaJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomePlaceAreaList &vecList, string& retJsonMsg)
{
    int iRet = 0;
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecTbUhomePlaceAreaList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        stuParkingPlaceInfoTab stuParkingPlaceInf;
        iRet = sdb.QueryParkingPlace(it->place_id, stuParkingPlaceInf);
        if (iRet != SYS_ERR_SUCCESS)
        {
            LOG_DEBUG("QueryParkingPlace parkingAareaId=[%ld] not found, continue...", it->parking_area_id);
            continue;
        }

        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, stuParkingPlaceInf.community_id))
        {
            LOG_DEBUG("community_id=[%ld] parking_area_id=[%ld] not in vecCommunityIdList, continue...", stuParkingPlaceInf.community_id, it->parking_area_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(stuParkingPlaceInf.community_id, stuMsgRoot.iMsgOrganId);

        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("parkingAreaId"     , it->parking_area_id, allocator);                // 区域id
            object.AddMember("placeId"           , it->place_id, allocator);                       // 车场id
            object.AddMember("name"              , it->name.c_str(), allocator);                   // 区域名称
            object.AddMember("code"              , it->code.c_str(), allocator);                   // 区域编码
            object.AddMember("floor"             , it->floor.c_str(), allocator);                  // 层
            object.AddMember("createTime"        , it->create_time.c_str(), allocator);            // 创建时间
            object.AddMember("status"            , it->status, allocator);                         // 状态
            object.AddMember("description"       , it->description.c_str(), allocator);            // 描述
            object.AddMember("thirdParkingAreaId", it->thread_parking_area_id.c_str(), allocator); // 第三方区域id
            object.AddMember("areaPosiNums"      , it->area_posi_nums, allocator);                 // 区域车位数
            object.AddMember("area"              , it->area.c_str(), allocator);                   // 区域面积
            object.AddMember("parkingFlag"       , it->parking_flag, allocator);                   // 停车标识
            object.AddMember("chargingStandard"  , it->charging_standard.c_str(), allocator);      // 收费标准
            object.AddMember("permitCards"       , it->permit_cards, allocator);                   // 最大车位数
            object.AddMember("parentAreaId"       , it->parent_area_id, allocator);                   // 父区域ID
            object.AddMember("changeTime"        , changeTime.c_str(), allocator);                   // 更新时间
        }
        else
        {
            object.AddMember("parkingAareaId", it->parking_area_id, allocator); // 区域id
            object.AddMember("placeId"       , it->place_id, allocator);        // 车场id
            object.AddMember("changeTime"	 , changeTime.c_str(), allocator);	// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 45-车道 parking_lane
int SendMsgToMq::PackParkingLaneJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingLaneList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecParkingLaneList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] lane_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->lane_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("laneId"      , it->lane_id, allocator);                // 车道id
            object.AddMember("communityId" , it->community_id, allocator);           // 小区id
            object.AddMember("prkingAreaId", it->parking_area_id, allocator);        // 区域id
            object.AddMember("doorId"      , it->door_id, allocator);                // 出入口id
            object.AddMember("placeId"     , it->place_id, allocator);               // 车场id
            object.AddMember("laneName"    , it->lane_name.c_str(), allocator);      // 车道名称
            object.AddMember("laneCode"    , it->lane_code.c_str(), allocator);      // 车道编码
            object.AddMember("thirdLaneId" , it->third_lane_id.c_str(), allocator);  // 第三方车道id
            object.AddMember("status"      , it->status, allocator);                 // 状态
            object.AddMember("description" , it->description.c_str(), allocator);    // 描述
            object.AddMember("changeTime"  , changeTime.c_str(), allocator);		 // 更新时间
        }
        else
        {
            object.AddMember("laneId", it->lane_id, allocator); 			// 车道id
            object.AddMember("changeTime", changeTime.c_str(), allocator);	// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 46-出入口 parking_door
int SendMsgToMq::PackParkingDoorJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingDoorList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecParkingDoorList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] door_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->door_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("doorId"       , it->door_id, allocator);                // 出入口id
            object.AddMember("communityId"  , it->community_id, allocator);           // 项目id
            object.AddMember("placeId"      , it->place_id, allocator);               // 车场id
            object.AddMember("sentryId"     , it->sentry_id, allocator);              // 岗亭id
            object.AddMember("parkingAreaId", it->parking_area_id, allocator);        // 区域id
            object.AddMember("doorName"     , it->door_name.c_str(), allocator);      // 出入口名称
            object.AddMember("doorCode"     , it->door_code.c_str(), allocator);      // 出入口编码
            object.AddMember("doorType"     , it->door_type, allocator);              // 出入口类型
            object.AddMember("thirdDoorId"  , it->third_door_id.c_str(), allocator);  // 第三方出入口id
            object.AddMember("status"       , it->status, allocator);                 // 状态
            object.AddMember("description"  , it->description.c_str(), allocator);    // 描述
            object.AddMember("changeTime"	, changeTime.c_str(), allocator);		  // 更新时间
        }
        else
        {
            object.AddMember("doorId", it->door_id, allocator); 			// 出入口id
            object.AddMember("changeTime", changeTime.c_str(), allocator);	// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 47-设备属性与属性值关系 tb_uhome_equipment_attr_val_rel
int SendMsgToMq::PackTbUhomeEquipAttrValRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentAttrValRelList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecTbUhomeEquipmentAttrValRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipmentAttrValRelId", it->equipment_attr_val_rel_id, allocator); // 关系id
            object.AddMember("equipmentAttrId"      , it->equipment_attr_id, allocator);         // 属性id
            object.AddMember("equipmentAttrValId"   , it->equipment_attr_val_id, allocator);     // 属性值id
            object.AddMember("changeTime"			, changeTime.c_str(), allocator);			 // 更新时间
        }
        else
        {
            object.AddMember("equipmentAttrValRelId", it->equipment_attr_val_rel_id, allocator); // 关系id
            object.AddMember("changeTime"			, changeTime.c_str(), allocator);			 // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}
// 48-设备与属性关系 tb_uhome_equipment_attr_rel
int SendMsgToMq::PackTbUhomeEquipAttrRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentAttrRelList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecTbUhomeEquipmentAttrRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("equipmentAttrValRelId", it->equipment_attr_val_rel_id, allocator); // 关系id
            object.AddMember("equipmentId"          , it->equipment_id, allocator);              // 设备id
            object.AddMember("equipmentAttrId"      , it->equipment_attr_id, allocator);         // 属性id
            object.AddMember("changeTime"			, changeTime.c_str(), allocator);			 // 更新时间
        }
        else
        {
            object.AddMember("equipmentAttrValRelId", it->equipment_attr_val_rel_id, allocator); // 关系id
            object.AddMember("changeTime"			, changeTime.c_str(), allocator);			 // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 49-停车卡 bill_parking_card
int  SendMsgToMq::PackBillParkingCardJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillParkingCardList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
    
    for (vecBillParkingCardList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] card_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->card_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("cardId"     , it->card_id, allocator);              // 卡id
            object.AddMember("cardTypeId" , it->card_type_id, allocator);         // 卡类型id
            object.AddMember("communityId", it->community_id, allocator);         // 小区id
            object.AddMember("effDate"    , it->eff_date.c_str(), allocator);     // 生效时间
            object.AddMember("expDate"    , it->exp_date.c_str(), allocator);     // 过期时间
            object.AddMember("cardCode"   , it->card_code.c_str(), allocator);    // 卡编码
            object.AddMember("cardName"   , it->card_name.c_str(), allocator);    // 卡名称
            object.AddMember("status"     , it->status, allocator);               // 状态
            object.AddMember("operatorId" , it->operator_id, allocator);          // 录入员工id
            object.AddMember("createTime" , it->create_date.c_str(), allocator);  // 创建时间
            object.AddMember("updateTime" , it->update_time.c_str(), allocator);  // 更新时间
            object.AddMember("statusChangeTime" , it->status_change_time.c_str(), allocator);  // 月卡状态改变时间
            object.AddMember("useEffDate" , it->use_eff_date.c_str(), allocator);  // 月卡充值使用生效时间
            object.AddMember("useExpDate" , it->use_exp_date.c_str(), allocator);  // 月卡充值使用失效时间
            object.AddMember("channel" , it->channel.c_str(), allocator);          // 录入渠道
            object.AddMember("seqId" , it->seq_id, allocator);                     // 费率ID
            object.AddMember("state" , it->state, allocator);                      // 月卡状态
            object.AddMember("relNums" , it->rel_nums, allocator);                 // 关联次数
            object.AddMember("fixParking" , it->fix_parking, allocator);           // 是否固定车位
            object.AddMember("custId" , it->cust_id, allocator);                   // 业主ID
            object.AddMember("parkingId" , it->parking_ids.c_str(), allocator);    // 车位ID列表 修改2018/7/23 一卡多位需求[2326],车位ID改为车位ID列表
            object.AddMember("placeId" , it->place_id, allocator);                 // 车场ID  
            object.AddMember("applyDate" , it->apply_date.c_str(), allocator);        
            object.AddMember("payMonth" , it->pay_month, allocator);                    
            object.AddMember("hopeEffectDate" , it->hope_effect_date.c_str(), allocator);

			if(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
			{
				object.AddMember("changeTime" , it->create_date.c_str(), allocator);  // 创建时间
			}
			else
			{
				object.AddMember("changeTime" , it->update_time.c_str(), allocator);  // 更新时间
			}
        }
        else
        {
            object.AddMember("cardId", it->card_id, allocator); // 卡id
            object.AddMember("changeTime", it->update_time.c_str(), allocator);  // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 卡类型授权信息 parking_card_type_auth
int SendMsgToMq::PackParkingCardTypeAuthJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingCardTypeAuthList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecParkingCardTypeAuthList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] card_type_auth_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->card_type_auth_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("cardTypeAuthId", it->card_type_auth_id, allocator);    // 卡类型授权表id
            object.AddMember("communityId"   , it->community_id, allocator);         // 项目id
            object.AddMember("cardTypeId"    , it->card_type_id, allocator);         // 卡类型id
            object.AddMember("laneId"        , it->lane_id, allocator);              // 车道id
            object.AddMember("effDate"       , it->eff_date.c_str(), allocator);     // 生效时间
            object.AddMember("expDate"       , it->exp_date.c_str(), allocator);     // 过期时间
            object.AddMember("createTime"    , it->create_time.c_str(), allocator);  // 创建时间
            object.AddMember("updateTime"    , it->update_time.c_str(), allocator);  // 更新时间
            object.AddMember("status"        , it->status, allocator);               // 状态
            object.AddMember("placeId"        , it->place_id, allocator);
            object.AddMember("parkingAreaId"  , it->parking_area_id, allocator);
			object.AddMember("changeTime"	 , changeTime.c_str(), allocator);		 // 更新时间
        }
        else
        {
            object.AddMember("cardTypeAuthId", it->card_type_auth_id, allocator); // 卡类型授权表id
            object.AddMember("changeTime", changeTime.c_str(), allocator);  	  // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 岗亭信息 parking_sentry
int SendMsgToMq::PackParkingSentryJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingSentryList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecParkingSentryList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] sentry_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->sentry_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("sentryId"     , it->sentry_id, allocator);               // 岗亭ID
            object.AddMember("communityId"  , it->community_id, allocator);            // 项目id
            object.AddMember("placeId"      , it->place_id, allocator);                // 车场ID
            object.AddMember("parkingAreaId", it->parking_area_id, allocator);         // 区域ID
            object.AddMember("sentryName"   , it->sentry_name.c_str(), allocator);     // 岗亭名称
            object.AddMember("sentryCode"   , it->sentry_code.c_str(), allocator);     // 岗亭编码
            object.AddMember("status"       , it->status, allocator);                  // 状态
            object.AddMember("thirdSentryId", it->third_sentry_id.c_str(), allocator); // 第三方岗亭ID
            object.AddMember("description"  , it->description.c_str(), allocator);     // 描述
            object.AddMember("changeTime"	, changeTime.c_str(), allocator);		   // 更新时间
        }
        else
        {
            object.AddMember("sentryId", it->sentry_id, allocator); // 岗亭ID
            object.AddMember("changeTime", changeTime.c_str(), allocator);// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 设备阀值采集模板 equipment_dt_template_detail_attr
int SendMsgToMq::PackEquipTemplateAttrJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentDtTemplateDetailAttrList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
	servicedb sdb(DB_NUM0, false);
	std::string strThirdCommunityId;
    for (vecEquipmentDtTemplateDetailAttrList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] dt_template_detail_attr_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->dt_template_detail_attr_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

        Value object(kObjectType);
		strThirdCommunityId.clear();
		if(0 != sdb.QueryThirdCommunityId(it->community_id, strThirdCommunityId))
		{
			LOG_ERROR("QueryThirdCommunityId error");
			return SYS_DB_QUERY_FAILED;
		}
		object.AddMember("eCommunityId", strThirdCommunityId.c_str(), allocator);        // 第三方项目id

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("dtTemplateDetailAttrId", it->dt_template_detail_attr_id, allocator); // 主键
            object.AddMember("communityId"           , it->community_id, allocator);               // 项目id
            object.AddMember("equipmentInstId"       , it->equipment_inst_id, allocator);          // 设备实例id
            object.AddMember("equipmentAttrId"       , it->equipment_attr_id, allocator);          // 数据id
            object.AddMember("organId"               , it->organ_id, allocator);                   // 组织机构id
            object.AddMember("weight"                , it->weight, allocator);                     // 权重
            object.AddMember("validType"             , it->valid_type.c_str(), allocator);         // 范围
            object.AddMember("validVal"              , it->valid_val.c_str(), allocator);          // 校验值
            object.AddMember("changeTime"			 , changeTime.c_str(), allocator);			   // 更新时间
        }
        else
        {
            object.AddMember("dtTemplateDetailAttrId", it->dt_template_detail_attr_id, allocator); // 主键
            object.AddMember("communityId"           , it->community_id, allocator);               // 项目id
            object.AddMember("equipmentInstId"       , it->equipment_inst_id, allocator);          // 设备实例id
            object.AddMember("equipmentAttrId"       , it->equipment_attr_id, allocator);          // 数据id
            object.AddMember("organId"               , it->organ_id, allocator);                   // 组织机构id
            object.AddMember("changeTime"			 , changeTime.c_str(), allocator);			   // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 设备阀值采集明细属性 equipment_threshold_attr
int SendMsgToMq::PackEquipThresholdAttrJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentThresHoldAttrList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
	servicedb sdb(DB_NUM0, false);
	std::string strThirdCommunityId;
    for (vecEquipmentThresHoldAttrList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] thresholdl_attr_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->thresholdl_attr_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

        Value object(kObjectType);
		strThirdCommunityId.clear();
		if(0 != sdb.QueryThirdCommunityId(it->community_id, strThirdCommunityId))
		{
			LOG_ERROR("QueryThirdCommunityId error");
			return SYS_DB_QUERY_FAILED;
		}
		object.AddMember("eCommunityId", strThirdCommunityId.c_str(), allocator);        // 第三方项目id

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("thresholdlAttrId", it->thresholdl_attr_id, allocator);  // 主键
            object.AddMember("equipmentInstId" , it->equipment_inst_id, allocator);   // 设备实例id
            object.AddMember("equipmentAttrId" , it->equipment_attr_id, allocator);   // 数据id
            object.AddMember("organId"         , it->organ_id, allocator);            // 组织机构id
            object.AddMember("communityId"     , it->community_id, allocator);        // 项目id
            object.AddMember("validType"       , it->valid_type.c_str(), allocator);  // 范围
            object.AddMember("validVal"        , it->valid_val.c_str(), allocator);   // 校验值
            object.AddMember("weight"          , it->weight, allocator);              // 权重
            object.AddMember("status"          , it->status, allocator);              // 状态
            object.AddMember("alarmType"       , it->alarm_type, allocator);          // 警告方式
            object.AddMember("conTime"        , it->con_time, allocator);             // 持续时间
            object.AddMember("changeTime"	   , changeTime.c_str(), allocator);	  // 更新时间
        }
        else
        {
            object.AddMember("thresholdlAttrId", it->thresholdl_attr_id, allocator);  // 主键
            object.AddMember("communityId"     , it->community_id, allocator);        // 项目id
            object.AddMember("equipmentInstId" , it->equipment_inst_id, allocator);   // 设备实例id
            object.AddMember("equipmentAttrId" , it->equipment_attr_id, allocator);   // 数据id
            object.AddMember("organId"         , it->organ_id, allocator);            // 组织机构id
            object.AddMember("changeTime"	   , changeTime.c_str(), allocator);	  // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 月卡类型车位关系表	parking_card_type_parking_rel
int SendMsgToMq::PackCardTypeParkingRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecCardTypeParkingRelList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecCardTypeParkingRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] rel_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->rel_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("relId"          , it->rel_id, allocator);                // 主键
            object.AddMember("cardTypeId"     , it->card_type_id, allocator);          // 月卡类型ID
            object.AddMember("communityId"    , it->community_id, allocator);          // 项目ID
            object.AddMember("placeId"        , it->place_id, allocator);              // 车场ID
            object.AddMember("parkingId"      , it->parking_id, allocator);            // 车位ID
            object.AddMember("status"         , it->status, allocator);                // 状态
            object.AddMember("createDate"     , it->create_date.c_str(), allocator);   // 创建时间
            object.AddMember("updateDate"     , it->update_date.c_str(), allocator);            // 更新时间
            object.AddMember("changeTime"	  , changeTime.c_str(), allocator);	  		// 更新时间
        }
        else
        {
            object.AddMember("relId", it->rel_id, allocator);  // 主键
            object.AddMember("changeTime", changeTime.c_str(), allocator);// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 55-楼层表tb_uhome_floor
int SendMsgToMq::PackTbUhomeFloorJsonMsg(stuRetMsgRoot& stuMsgRoot, vecStuTbUhomeFloorList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecStuTbUhomeFloorList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] floor_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->floor_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("floorId"          , it->floor_id, allocator);            //楼层ID
            object.AddMember("communityId"      , it->community_id, allocator);        //项目ID
            object.AddMember("floorCode"        , it->floor_code.c_str(), allocator);  //楼层编码
            object.AddMember("floorName"        , it->floor_name.c_str(), allocator);  //楼层名称
            object.AddMember("buildId"          , it->build_id, allocator);            //楼栋ID
            object.AddMember("unitId"           , it->unit_id, allocator);             //单元标识
            object.AddMember("floorStatus"      , it->status, allocator);              //楼层状态
            object.AddMember("thirdFloorId"     , it->thirdFloorId.c_str(), allocator);//第三方楼层Id
            object.AddMember("floorIndex"       , it->floor_index, allocator);         //楼层顺序
            object.AddMember("changeTime"		, changeTime.c_str(), allocator);	   // 更新时间
        }
        else
        {
            object.AddMember("floorId", it->floor_id, allocator);                      //空间资源ID
            object.AddMember("thirdFloorId"     , it->thirdFloorId.c_str(), allocator);//第三方楼层Id
            object.AddMember("changeTime"		, changeTime.c_str(), allocator);	   // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

// 56-租赁逻辑资源表res_lese
int SendMsgToMq::PackResLeaseJsonMsg(stuRetMsgRoot& stuMsgRoot, vecStuResLeaseList &vecList, string& retJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    //获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecStuResLeaseList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] res_id=[%ld] not in vecCommunityIdList, continue...", it->community_id, it->res_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("resId"            , it->res_id, allocator);              //空间资源ID
            object.AddMember("communityId"      , it->community_id, allocator);        //项目ID
            object.AddMember("resCode"          , it->res_code.c_str(), allocator);    //空间资源编码
            object.AddMember("resFileCode"      , it->res_file_code.c_str(), allocator);   //资源档案编号
            object.AddMember("resName"          , it->res_name.c_str(), allocator);    //空间资源名称
            object.AddMember("resType"          , it->res_type, allocator);            //空间资源类型
            object.AddMember("resStyle"         , it->res_style, allocator);           //资源性质
            object.AddMember("buildArea"        , it->build_area.c_str(), allocator);  //建筑面积
            object.AddMember("usedArea"         , it->used_area.c_str(), allocator);   //使用面积
            object.AddMember("billArea"         , it->bill_area.c_str(), allocator);   //计租面积
            object.AddMember("billMode"         , it->bill_mode, allocator);           //计租模式
            object.AddMember("leaseMode"        , it->lease_mode, allocator);          //是否可租
            object.AddMember("resPurpose"       , it->res_purpose, allocator);         //资源用途
            object.AddMember("busiStatus"       , it->busi_status, allocator);         //业务状态
            object.AddMember("resStatus"        , it->res_status, allocator);          //空间资源状态
            object.AddMember("leaseStatus"      , it->lease_status, allocator);        //租赁状态(0关闭1放租)
            object.AddMember("apartmentId"      , it->apartment_id, allocator);        //房间:户型ID
            object.AddMember("hall"             , it->hall, allocator);                //房间:厅
            object.AddMember("room"             , it->room, allocator);                //房间:室
            object.AddMember("toilet"           , it->toilet, allocator);              //房间:卫
            object.AddMember("direction"        , it->direction, allocator);           //房间:朝向
            object.AddMember("buildId"          , it->build_id, allocator);            //楼栋ID
            object.AddMember("unitId"           , it->unit_id, allocator);             //单元ID
            object.AddMember("floorId"          , it->floor_id, allocator);            //楼层ID
            object.AddMember("management_type"  , it->management_type, allocator);     //经营方式 1.租赁经营，2多种经营
            object.AddMember("changeTime"		, changeTime.c_str(), allocator);	   //更新时间
        }
        else
        {
            object.AddMember("resId", it->res_id, allocator);  //空间资源ID
            object.AddMember("changeTime"		, changeTime.c_str(), allocator);//更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    retJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

int SendMsgToMq::PackOrgComRelPositionMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeCommPosiList& vecList, string& strJsonMsg)
{
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    for (vecTbUhomeCommPosiList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%ld] not in vecCommunityIdList, continue...", it->community_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        Value object(kObjectType);

        if (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
        {
            stuTbUhomeCommunityPositionTab position;
            object.AddMember("organId", it->community_id, allocator);                         // 项目id
            int iRet = sdb.QueryPositionInfoByCommId(it->community_id, position);
                
            if(SYS_ERR_SUCCESS == iRet)
            {
                object.AddMember("positionId", position.position_id, allocator);                 // 位置ID
                object.AddMember("positionClass", position.position_type, allocator);            // 位置分类
                object.AddMember("positionType", position.sub_position_type, allocator);         // 位置类型
                object.AddMember("picture", position.position_picture_path.c_str(), allocator);  // 位置图片路径
                object.AddMember("remark", position.description.c_str(), allocator);             // 描述
                object.AddMember("positionName", position.position_name.c_str(), allocator);     // 位置名称
                object.AddMember("status", position.state, allocator);                           // 状态
                object.AddMember("changeTime", position.create_date.c_str(), allocator);         // 创建时间
            }
            else
            {
                object.AddMember("positionId", "", allocator);                                   // 位置ID
                object.AddMember("positionClass", "", allocator);                                // 位置分类
                object.AddMember("positionType", "", allocator);                                 // 位置类型
                object.AddMember("picture", "", allocator);                                      // 位置图片路径
                object.AddMember("remark", "", allocator);                                       // 描述
                object.AddMember("positionName", "", allocator);                                 // 位置名称
                object.AddMember("status", "", allocator);                                       // 状态
                object.AddMember("changeTime", "", allocator);                                   // 创建时间
            }

            // 查询区域位置对应表
            stuAreaPositionTab stuAreaPositionInf;
            iRet = sdb.QueryAreaPositionInf(it->community_id, position.position_id, stuAreaPositionInf);

            if(0 == iRet)
            {
                object.AddMember("areaId", stuAreaPositionInf.area_id, allocator);               // 区域ID
            }
            else
            {
                object.AddMember("areaId", "", allocator);                                       // 区域ID
            }

        }
        else
        {
            continue;
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

int SendMsgToMq::PackAcctItemTypeJsonMsg(stuRetMsgRoot& stuMsgRoot, vecAcctItemTypeList& vecList, string& strJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecAcctItemTypeList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("AcctItemTypeId", it->AcctItemTypeId, allocator);                              // 账目类型Id
            object.AddMember("AcctItemTypeName", it->AcctItemTypeName.c_str(), allocator);                          // 账目类型名称
            object.AddMember("AcctItemTypeCode", it->AcctItemTypeCode.c_str(), allocator);                          // 账目类型编码
            object.AddMember("status", it->status, allocator);                                              // 状态 1有效 ，其他无效
            object.AddMember("changeTime", changeTime.c_str(), allocator);									 // 更新时间
        }
        else
        {
            object.AddMember("AcctItemTypeId", it->AcctItemTypeId, allocator);                              // 账目类型Id
            object.AddMember("changeTime", changeTime.c_str(), allocator);									// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

int SendMsgToMq::PackFeeGroupTypeJsonMsg(stuRetMsgRoot& stuMsgRoot, vecFeeGroupTypeList& vecList, string& strJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecFeeGroupTypeList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea, stuMsgRoot.strBaseCode, it->organId, 0))
        {
            LOG_DEBUG("organ_id=[%ld] not in vecOrganList, continue...", it->organId);
            continue;
        }
		
		stuMsgRoot.iMsgOrganId = it->organId;
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("feeGroupTypeId", it->feeGroupTypeId, allocator);                              // 费用科目组Id
            object.AddMember("feeGroupTypeName", it->feeGroupTypeName.c_str(), allocator);                  // 费用科目组名称
            object.AddMember("organId", it->organId, allocator);                                            // 组织机构Id
            object.AddMember("groupCode", it->groupCode.c_str(), allocator);                                // 费用科目组编码
            object.AddMember("status", it->status, allocator);                                              // 状态 1有效 ，其他无效
            object.AddMember("createTime", it->createTime.c_str(), allocator);                              // 创建时间
            object.AddMember("updateTime", it->updateTime.c_str(), allocator);                              // 更新时间
            object.AddMember("multiBiz", it->multiBiz, allocator);                                          // 是否多项经营：1是，0否
            object.AddMember("changeTime", changeTime.c_str(), allocator);									 // 更新时间
        }
        else
        {
            object.AddMember("feeGroupTypeId", it->feeGroupTypeId, allocator);                              // 费用科目组Id            
            object.AddMember("organId", it->organId, allocator);                                            // 组织机构Id
            object.AddMember("changeTime", changeTime.c_str(), allocator);									 // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS;
}

int SendMsgToMq::PackFeeItemTypeJsonMsg(stuRetMsgRoot& stuMsgRoot, vecFeeItemTypeList& vecList, string& strJsonMsg)
{
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecFeeItemTypeList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea, stuMsgRoot.strBaseCode, it->organId, 0))
        {
            LOG_DEBUG("organ_id=[%ld] not in vecOrganList, continue...", it->organId);
            continue;
        }
		
		stuMsgRoot.iMsgOrganId = it->organId;
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("organId", it->organId, allocator);                                            // 组织机构Id
            object.AddMember("feeItemTypeId", it->feeItemTypeId, allocator);                                // 费用科目Id
            object.AddMember("groupId", it->groupId, allocator);                                            // 费用科目组ID
            object.AddMember("feeItemTypeName", it->feeItemTypeName.c_str(), allocator);                    // 费用科目组名称
            object.AddMember("feeItemTypeCode", it->feeItemTypeCode.c_str(), allocator);                    // 费用科目组编码
            object.AddMember("englishName", it->englishName.c_str(), allocator);                            // 给用科目组英文名称
            object.AddMember("status", it->status, allocator);                                              // 状态 1：有效 其他：无效
            object.AddMember("createTime", it->createTime.c_str(), allocator);                              // 创建时间
            object.AddMember("taxRate", it->taxRate, allocator);                                            // 本金增值税率
            object.AddMember("rateDay", it->rateDay, allocator);                                            // 开始计算滞纳金日
            object.AddMember("rateMonth", it->rateMonth, allocator);                                        // 第几个月后开始计算滞纳金
            object.AddMember("exemptDays", it->exemptDays, allocator);                                      // 豁免天数
            object.AddMember("lfeeRate", it->lfeeRate, allocator);                                          // 滞纳金率，万分之几（例如：万分之五，则填5）
            object.AddMember("ltaxRate", it->ltaxRate, allocator);                                          // 滞纳金增值税税率
            object.AddMember("lfeeMode", it->lfeeMode, allocator);                                          // 滞纳金计算模式：1按天，2按月
            object.AddMember("lfeeDayType", it->lfeeDayType, allocator);                                    // 滞纳金开始计算日期：1常规设置，2自定义设置
            object.AddMember("lfeeRefType", it->lfeeRefType, allocator);                                    // 滞纳金计算参考时间类型：1应收账期，2应收日期
            object.AddMember("lfeePrecision", it->lfeePrecision, allocator);                                // 滞纳金精度：1分，2角，3元
            object.AddMember("lfeeModMethod", it->lfeeModMethod, allocator);                                // 滞纳金圆整方式：1向下，2向上，3四舍五入
            object.AddMember("changeTime", changeTime.c_str(), allocator);									// 更新时间     
        }
        else
        {
            object.AddMember("organId", it->organId, allocator);                                            // 组织机构Id
            object.AddMember("feeItemTypeId", it->feeItemTypeId, allocator);                                // 费用科目Id
            object.AddMember("groupId", it->groupId, allocator);                                            // 费用科目组ID
            object.AddMember("changeTime", changeTime.c_str(), allocator);									// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS; 
}

int SendMsgToMq::PackBillAcctFeeItemJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillAcctFeeItemList& vecList, string& strJsonMsg)
{
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecBillAcctFeeItemList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        int iRet = sdb.queryOrganIdByfeeItemTypeId(it->organId, it->feeGroupTypeId);

        if(SYS_ERR_SUCCESS != iRet)
        {
            LOG_ERROR("query organId error,organ_id = [%ld]", it->organId);
        }
        
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea, stuMsgRoot.strBaseCode, it->organId, 0))
        {
            LOG_DEBUG("organ_id=[%ld] not in vecOrganList, continue...", it->organId);
            continue;
        }

		stuMsgRoot.iMsgOrganId = it->organId;
		
        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("seqId", it->seqId, allocator);                                                // 关联关系Id
            object.AddMember("AcctItemTypeId", it->AcctItemTypeId, allocator);                              // 账目类型Id
            object.AddMember("feeGroupTypeId", it->feeGroupTypeId, allocator);                              // 费用科目Id
            object.AddMember("organId", it->organId, allocator);                                            // 组织机构Id
            object.AddMember("status", it->status, allocator);                                              // 状态 1：有效 其他：无效
            object.AddMember("createTime", it->createTime.c_str(), allocator);                              // 创建时间
            object.AddMember("changeTime", changeTime.c_str(), allocator);									// 更新时间
        }
        else
        {
            object.AddMember("seqId", it->seqId, allocator);                                                // 关联关系Id
            object.AddMember("AcctItemTypeId", it->AcctItemTypeId, allocator);                              // 账目类型Id
            object.AddMember("feeGroupTypeId", it->feeGroupTypeId, allocator);                              // 费用科目组Id
            object.AddMember("organId", it->organId, allocator);                                            // 组织机构Id
            object.AddMember("changeTime", changeTime.c_str(), allocator);									// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS; 
}


int SendMsgToMq::PackTbUhomeRegionJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeRegionList& vecList, string& strJsonMsg)
{
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
    for (vecTbUhomeRegionList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {

        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("regionId", it->regionId, allocator);                                          // 区域Id
            object.AddMember("level", it->level, allocator);                                                // 层级:0级为省、1级为市、2级为取
            object.AddMember("name", it->name.c_str(), allocator);                                          // 区域名称
            object.AddMember("pyName", it->pyName.c_str(), allocator);                                      // 区域名称拼音
            object.AddMember("code", it->code.c_str(), allocator);                                          // 编码
            object.AddMember("remark", it->remark.c_str(), allocator);                                      // 备注
            object.AddMember("parentRegionId", it->parentRegionId, allocator);                              // 父表示,-1标识顶级
            object.AddMember("alias", it->alias.c_str(), allocator);                                        // 别名
            object.AddMember("status", it->status, allocator);                                              // 状态:0是无效,1是有效
            object.AddMember("createTime", it->createTime.c_str(), allocator);                              // 创建时间
            object.AddMember("updateTime", it->updateTime.c_str(), allocator);                              // 更新时间

			if(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0)
			{
				object.AddMember("changeTime", it->createTime.c_str(), allocator);                              // 创建时间
			}
			else
			{
				object.AddMember("changeTime", it->updateTime.c_str(), allocator);                              // 更新时间
			}
        }
        else
        {
            object.AddMember("regionId", it->regionId, allocator);                                          // 区域Id
            object.AddMember("changeTime", it->updateTime.c_str(), allocator);                              // 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS; 
}


int SendMsgToMq::PackPersonBlackWhiteJsonMsg(stuRetMsgRoot& stuMsgRoot, vecPersonBlackWhiteList& vecList, string& strJsonMsg)
{
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecPersonBlackWhiteList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%d] id=[%d] not in vecCommunityIdList, continue...", it->community_id, it->id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);
		
        // 状态为审核不下发(删除时除外)
        if(2 == it->status && stuMsgRoot.strChangeType.compare(CHANGE_TYPE_DEL) != 0)
        {
            LOG_INFO("status is [%d], drop message", it->status);
            continue;
        }

        Value object(kObjectType);

        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
            object.AddMember("id", it->id, allocator);                                          // 黑白名单记录ID
            object.AddMember("communityId", it->community_id, allocator);                       // 项目ID
            object.AddMember("personName", it->person_name.c_str(), allocator);                 // 人员姓名
            object.AddMember("personType", it->person_type, allocator);                         // 人员类型：1客户 2员工
            object.AddMember("objId", it->obj_id, allocator);                                   // 客户/员工ID (预留字段)
            object.AddMember("type", it->type, allocator);                                      // 1黑名单 2白名单
            object.AddMember("certiType", it->certi_type, allocator);                           // 证件类型
            object.AddMember("certiNbr", it->certi_nbr.c_str(), allocator);                     // 证件号码
            object.AddMember("custPhone", it->cust_phone.c_str(), allocator);                   // 客户电话
            object.AddMember("carNo", it->car_no.c_str(), allocator);                           // 车牌
            
            vector<string> headPics;
            split(it->head_pic, headPics);

#if 0		
            int num = 0,nRet = 0;
			string headPicStr[3];
			CacheChunk chunk;
            for(auto iter = headPics.begin(); iter != headPics.end() && num < 3; ++iter, ++num)
            {
            	headPicStr[num] = "";
                string path =  g_BWPicPrefix + *iter;

				if(strlen(g_BWPicPrefix) == 0 || (*iter).empty())
				{
					continue;
				}
				
			    chunk.size = 0;
            	nRet = download(path, chunk);
				if(nRet == 0)
				{
					CBase64::Encode((const unsigned char *)chunk.memory, (unsigned long) chunk.size, headPicStr[num]);
				}
            }
#else
			int num = 0;
			string headPicUrl[3];
			string headPicStr[3];
            for(auto iter = headPics.begin(); iter != headPics.end() && num < 3; ++iter, ++num)
            {
            	if((*iter).empty())
            	{
            		headPicUrl[num] = "";
            		headPicStr[num] = "";
            	}
				else
				{
					headPicUrl[num] = *iter;
					headPicStr[num] = "replaceimg->" + *iter + "<-replaceimg";  					//由消费者替换为头像base64内容
				}   	
            }
#endif
            object.AddMember("headPicUrl1", headPicUrl[0].c_str(), allocator);					// 头像url1
            object.AddMember("headPicUrl2", headPicUrl[1].c_str(), allocator);					// 头像url2
            object.AddMember("headPicUrl3", headPicUrl[2].c_str(), allocator);					// 头像url3
			object.AddMember("headPic1", headPicStr[0].c_str(), allocator);						// 头像1
            object.AddMember("headPic2", headPicStr[1].c_str(), allocator);						// 头像2
            object.AddMember("headPic3", headPicStr[2].c_str(), allocator);						// 头像3
            
            object.AddMember("status", it->status, allocator);                                  // 1有效 3无效
            object.AddMember("effTime", it->eff_time.c_str(), allocator);                       // 起始日期
            object.AddMember("expTime", it->exp_time.c_str(), allocator);                       // 结束日期
            object.AddMember("changeTime", changeTime.c_str(), allocator);						// 更新时间
        }
        else
        {
            object.AddMember("id", it->id, allocator);                                          // 黑白名单记录ID
            object.AddMember("communityId", it->community_id, allocator);                       // 项目ID
            object.AddMember("changeTime", changeTime.c_str(), allocator);						// 更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        //LOG_DEBUG("data is empty, return");
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS; 
}

// 66-土地
int SendMsgToMq::PackBlankJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBlankList& vecList, string& strJsonMsg)
{
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecBlankList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%d] blank_id=[%d] not in vecCommunityIdList, continue...", it->community_id, it->blank_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

		//获取第三方项目ID
		string thirdCommunityId = "";
		sdb.QueryThirdCommunityId(it->community_id,thirdCommunityId);
			
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
			object.AddMember("communityId", it->community_id, allocator);
			object.AddMember("thirdCommunityId", thirdCommunityId.c_str(), allocator);
			object.AddMember("blankId", it->blank_id, allocator);
			object.AddMember("thirdBlankId", it->third_blank_id.c_str(), allocator);
			object.AddMember("blankCode", it->blank_code.c_str(), allocator);
			object.AddMember("blankName", it->blank_name.c_str(), allocator);
			object.AddMember("province", it->province, allocator);
			object.AddMember("city", it->city, allocator);
			object.AddMember("region", it->region, allocator);
			object.AddMember("address", it->address.c_str(), allocator);
			object.AddMember("buildArea", it->build_area.c_str(), allocator);
			object.AddMember("blankStatus", it->blank_status, allocator);
			object.AddMember("reslandType", it->resland_type, allocator);
			object.AddMember("landPrice", it->land_price.c_str(), allocator);
			object.AddMember("theNo", it->the_no.c_str(), allocator);
			object.AddMember("approvalDate", it->approval_date, allocator);
			object.AddMember("serviceLife", it->service_life.c_str(), allocator);
			object.AddMember("landuseType", it->landuse_type, allocator);
			object.AddMember("landuse", it->landuse, allocator);
			object.AddMember("modeOper", it->mode_oper, allocator);
			object.AddMember("acreage", it->acreage.c_str(), allocator);
			object.AddMember("landRate", it->land_rate.c_str(), allocator);
			object.AddMember("isCertificate", it->is_certificate, allocator);
			object.AddMember("startDate", it->start_date, allocator);
			object.AddMember("endDate", it->end_date, allocator);
			object.AddMember("redlineArea", it->redline_area.c_str(), allocator);
			object.AddMember("leaseStatus", it->lease_status, allocator);
			object.AddMember("changeTime", changeTime.c_str(), allocator);					
        }
        else
        {
			object.AddMember("communityId", it->community_id, allocator);				//项目ID
			object.AddMember("thirdCommunityId", thirdCommunityId.c_str(), allocator);	//第三方项目ID
			object.AddMember("blankId", it->blank_id, allocator);						//土地ID
			object.AddMember("thirdBlankId", it->third_blank_id.c_str(), allocator);	//第三方土地ID
			object.AddMember("changeTime", changeTime.c_str(), allocator);
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS; 
}

// 67-公共区域
int SendMsgToMq::PackPubAreaJsonMsg(stuRetMsgRoot& stuMsgRoot, vecPubAreaList& vecList, string& strJsonMsg)
{
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecPubAreaList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%d] pubarea_id=[%d] not in vecCommunityIdList, continue...", it->community_id, it->pubarea_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

		//获取第三方项目ID
		string thirdCommunityId = "";
		sdb.QueryThirdCommunityId(it->community_id,thirdCommunityId);
		
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
			object.AddMember("communityId", it->community_id, allocator);				//项目id
			object.AddMember("thirdCommunityId", thirdCommunityId.c_str(), allocator);	//第三方项目ID
			object.AddMember("pubAreaId", it->pubarea_id, allocator);					//公共区域Id
			object.AddMember("thirdPubAreaId", it->third_pubarea_id.c_str(), allocator);//第三方公共区域Id
			object.AddMember("pubAreaCode", it->pubarea_code.c_str(), allocator);		//公共区域编码
			object.AddMember("pubAreaName", it->pubarea_name.c_str(), allocator);		//公共区域名称
			object.AddMember("pubArea", it->pub_area.c_str(), allocator);				//公共区域面积
			object.AddMember("pubAreaStatus", it->pubarea_status, allocator);			//状态

			string strPubAreaTyeName = "";
			if(it->pubarea_type > 0)
			{
				sdb.getOrganDictionaryById(it->pubarea_type, strPubAreaTyeName);				
			}
			object.AddMember("pubAreaTypeName", strPubAreaTyeName.c_str(), allocator);	//公共区域类型名称
			object.AddMember("changeTime", changeTime.c_str(), allocator);				//更新时间	
        }
        else
        {
			object.AddMember("communityId", it->community_id, allocator);				//项目id
			object.AddMember("thirdCommunityId", thirdCommunityId.c_str(), allocator);	//第三方项目ID
			object.AddMember("pubAreaId", it->pubarea_id, allocator);					//公共区域Id
			object.AddMember("thirdPubAreaId", it->third_pubarea_id.c_str(), allocator);//第三方公共区域Id
			object.AddMember("changeTime", changeTime.c_str(), allocator);				//更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS; 
}

// 68-场地资源
int SendMsgToMq::PackFieldJsonMsg(stuRetMsgRoot& stuMsgRoot, vecFieldList& vecList, string& strJsonMsg)
{
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecFieldList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%d] field_id=[%d] not in vecCommunityIdList, continue...", it->community_id, it->field_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

		//获取第三方项目ID
		string thirdCommunityId = "";
		sdb.QueryThirdCommunityId(it->community_id,thirdCommunityId);
		
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
			object.AddMember("communityId", it->community_id, allocator); 			//项目id
			object.AddMember("thirdCommunityId", thirdCommunityId.c_str(), allocator);	//第三方项目ID
			object.AddMember("fieldId", it->field_id, allocator);					//场地I
			object.AddMember("thirdFieldId", it->third_field_id.c_str(), allocator);//第三方场地Id
			object.AddMember("fieldCode", it->field_code.c_str(), allocator);		//场地CODE
			object.AddMember("fieldName", it->field_name.c_str(), allocator);		//场地名称		
			object.AddMember("fieldArea", it->field_area, allocator);				//占地面积
			object.AddMember("workingDesc", it->working_desc.c_str(), allocator);	//营业时间描述
			object.AddMember("fieldDesc", it->field_desc.c_str(), allocator);		//场地备注
			object.AddMember("fieldState", it->field_state, allocator);				//场地状态
			object.AddMember("leaseStatus", it->lease_status, allocator);			//0:不可租 1:可租

			string strFieldTypeName = "";
			if(it->field_type > 0)
			{
				sdb.getOrganDictionaryById(it->field_type, strFieldTypeName);
			}
			object.AddMember("fieldTypeName", strFieldTypeName.c_str(), allocator);	//场地类型名称
			object.AddMember("changeTime", changeTime.c_str(), allocator);			//更新时间	
        }
        else
        {
			object.AddMember("communityId", it->community_id, allocator); 			//项目id
			object.AddMember("thirdCommunityId", thirdCommunityId.c_str(), allocator);	//第三方项目ID
			object.AddMember("fieldId", it->field_id, allocator);					//场地I
			object.AddMember("thirdFieldId", it->third_field_id.c_str(), allocator);//第三方场地Id
			object.AddMember("changeTime", changeTime.c_str(), allocator);			//更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

    return SYS_ERR_SUCCESS; 
}

// 69-广告位资源
int SendMsgToMq::PackBillboardJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillboardList& vecList, string& strJsonMsg)
{
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);

	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecBillboardList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, it->community_id))
        {
            LOG_DEBUG("community_id=[%d] billboard_id=[%d] not in vecCommunityIdList, continue...", it->community_id, it->billboard_id);
            continue;
        }

		//查询虚拟组织机构id
		GetVirtualOrganId(it->community_id, stuMsgRoot.iMsgOrganId);

		//获取第三方项目ID
		string thirdCommunityId = "";
		sdb.QueryThirdCommunityId(it->community_id,thirdCommunityId);
		
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
			object.AddMember("communityId", it->community_id, allocator);						//项目id
			object.AddMember("thirdCommunityId", thirdCommunityId.c_str(), allocator);			//第三方项目ID
			object.AddMember("billboardId", it->billboard_id, allocator);						//广告位Id
			object.AddMember("thirdBillboardId", it->third_billboard_id.c_str(), allocator);	//第三方广告位Id
			object.AddMember("billboardCode", it->billboard_code.c_str(), allocator);			//广告位CODE
			object.AddMember("billboardName", it->billboard_name.c_str(), allocator);			//广告位名称
			object.AddMember("billboardType", it->billboard_type, allocator);					//广告位类型名称
			object.AddMember("billboardNature", it->billboard_nature, allocator);				//广告位性质
			object.AddMember("billboardSpec", it->billboard_spec.c_str(), allocator);			//规格尺寸
			object.AddMember("billboardState", it->billboard_state, allocator);				//广告位状态
			object.AddMember("developType", it->develop_type.c_str(), allocator);				//招商类别
			object.AddMember("billboardDesc", it->billboard_desc.c_str(), allocator);			//广告位备注
			object.AddMember("leaseStatus", it->lease_status, allocator);						//0:不可租 1:可租
			object.AddMember("changeTime", changeTime.c_str(), allocator);						//更新时间

			string strBillboardTypeName = "";
			if(it->billboard_type > 0)
			{
				sdb.getOrganDictionaryById(it->billboard_type, strBillboardTypeName);
			}
			object.AddMember("billboardTypeName", strBillboardTypeName.c_str(), allocator);	//场地类型名称
			
        }
        else
        {
			object.AddMember("communityId", it->community_id, allocator);						//项目id
			object.AddMember("thirdCommunityId", thirdCommunityId.c_str(), allocator);			//第三方项目ID
			object.AddMember("billboardId", it->billboard_id, allocator);						//广告位Id
			object.AddMember("thirdBillboardId", it->third_billboard_id.c_str(), allocator);	//第三方广告位Id
			object.AddMember("changeTime", changeTime.c_str(), allocator);						//更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

	return SYS_ERR_SUCCESS;
}

int SendMsgToMq::PackDoorAdminUserAccessJsonMsg(stuRetMsgRoot &stuMsgRoot, vecDoorAdminUserAccessTabList &vecList, string &strJsonMsg)
{
	servicedb sdb(DB_NUM0, false);
	Document document;
	Document::AllocatorType& allocator = document.GetAllocator();

	Value root(kObjectType);
	Value array(kArrayType);

	root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
	root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
	root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
	root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);


	long lOrganId, lCommunityId;
	string changeTime = publicFuc::getCurrentTime();
	for (vecDoorAdminUserAccessTabList::iterator it = vecList.begin(); it != vecList.end(); ++it)
	{
		lOrganId = ::atoi(it->organId.c_str());
		lCommunityId = ::atoi(it->communityId.c_str());
		if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,lOrganId, lCommunityId))
		{
			LOG_DEBUG("community_id=[%d] accessId=[%s] not in vecCommunityIdList, continue...", lCommunityId, it->accessId.c_str());
			continue;
		}

		//查询虚拟组织机构id
		GetVirtualOrganId(lCommunityId, stuMsgRoot.iMsgOrganId);

		Value object(kObjectType);
		object.AddMember("changeTime", changeTime.c_str(), allocator);			//更新时间
		if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
			(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
		{
			object.AddMember("accessId", it->accessId.c_str(), allocator);			//授权标识
			object.AddMember("doorId", it->doorId.c_str(), allocator);				//门禁标识
			object.AddMember("userId", it->userId.c_str(), allocator);				//员工标识
			object.AddMember("organId", it->organId.c_str(), allocator);			//组织机构ID
			object.AddMember("communityId", it->communityId.c_str(), allocator);	//所属项目
			object.AddMember("status", it->status.c_str(), allocator);				//状态 1：正在使用 2：禁用 -1：删除
			object.AddMember("startTime", it->startTime.c_str(), allocator);		//生效时间，格式 yy-mm-dd hh:MM-ss
			object.AddMember("endTime", it->endTime.c_str(), allocator);			//失效时间，格式 yy-mm-dd hh:MM-ss

		}
		else
		{
			object.AddMember("accessId", it->accessId.c_str(), allocator);			//授权标识
			object.AddMember("doorId", it->doorId.c_str(), allocator);				//门禁标识
			object.AddMember("userId", it->userId.c_str(), allocator);				//员工标识
			object.AddMember("organId", it->organId.c_str(), allocator);			//组织机构ID
			object.AddMember("communityId", it->communityId.c_str(), allocator);	//所属项目
		}
		
		array.PushBack(object, allocator);
	}

	if (array.Empty())
	{
		return SYS_MC_DATA_DROPED;
	}

	root.AddMember("data", array, allocator);

	StringBuffer buffer;
	Writer<StringBuffer> writer(buffer);
	root.Accept(writer);
	strJsonMsg = buffer.GetString();

	return SYS_ERR_SUCCESS;
}

int SendMsgToMq::PackDoorUserAccessFullJsonMsg(stuRetMsgRoot &stuMsgRoot, vecDoorUserAccessFullTabList &vecList, string &strJsonMsg)
{
	Document document;
	Document::AllocatorType& allocator = document.GetAllocator();

	Value root(kObjectType);
	Value array(kArrayType);

	root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
	root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
	root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
	root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	long lCommunityId;
	string changeTime = publicFuc::getCurrentTime();
	for (vecDoorUserAccessFullTabList::iterator it = vecList.begin(); it != vecList.end(); ++it)
	{
		lCommunityId = ::atoi(it->communityId.c_str());
		if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, lCommunityId))
		{
			LOG_DEBUG("community_id=[%d] accessId=[%s] not in vecCommunityIdList, continue...", lCommunityId, it->accessId.c_str());
			continue;
		}

		//查询虚拟组织机构id
		GetVirtualOrganId(lCommunityId, stuMsgRoot.iMsgOrganId);

		Value object(kObjectType);
		object.AddMember("changeTime", changeTime.c_str(), allocator);			//更新时间
		if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
			(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
		{
			object.AddMember("accessId", it->accessId.c_str(), allocator);	//授权标识
			object.AddMember("doorId", it->doorId.c_str(), allocator);		//门禁ID
			object.AddMember("doorType", it->doorType.c_str(), allocator);	//授权门禁类型 1:普通门 2：蓝牙门 3：二维码门 4：人脸识别门
			object.AddMember("name", it->name.c_str(), allocator);		//授权门禁名称
			object.AddMember("flag", it->flag.c_str(), allocator);		//授权门禁标识 0表示大门 1表示楼栋门禁
			object.AddMember("ssid", it->ssid.c_str(), allocator);		//授权门禁设备的ssid
			object.AddMember("deviceid", it->deviceid.c_str(), allocator);	//授权门禁设备的id
			object.AddMember("devicetype", it->devicetype.c_str(), allocator); //授权门禁设备类型 1: 优家园 2: 亲邻科技 3: 新设备 4: 大豪科技 5: 智锁ikey
			object.AddMember("userId", it->userId.c_str(), allocator);		//授权用户ID
			object.AddMember("custId", it->custId.c_str(), allocator);		//授权客户ID
			object.AddMember("custName", it->custName.c_str(), allocator);	//授权客户姓名
			object.AddMember("custType", it->custType.c_str(), allocator);	//授权客户类型 查看类型
			object.AddMember("tel", it->tel.c_str(), allocator);		//授权客户手机号
			object.AddMember("communityId", it->communityId.c_str(), allocator); //项目标识
			object.AddMember("communityName", it->communityName.c_str(), allocator); //授权项目名称
			object.AddMember("buildId", it->buildId.c_str(), allocator);	//楼栋标识
			object.AddMember("buildName", it->buildName.c_str(), allocator);	//授权楼栋名称
			object.AddMember("unitId", it->unitId.c_str(), allocator);		//授权单元ID
			object.AddMember("unitName", it->unitName.c_str(), allocator);	//授权单元名称
			object.AddMember("houseId", it->houseId.c_str(), allocator);	//授权客户房屋ID
			object.AddMember("roomNo", it->roomNo.c_str(), allocator);		//授权客户房屋号
			object.AddMember("status", it->status.c_str(), allocator);		//状态 1：正在使用 2：禁用 -1：删除
			object.AddMember("startTime", it->startTime.c_str(), allocator);		//开始时间
			object.AddMember("endTime", it->endTime.c_str(), allocator);		//结束时间
			object.AddMember("createPerson", it->createPerson.c_str(), allocator);		//授权人
			object.AddMember("createTime", it->createTime.c_str(), allocator);		//授权时间
		}
		else
		{
			object.AddMember("accessId", it->accessId.c_str(), allocator);			//授权标识
			object.AddMember("communityId", it->communityId.c_str(), allocator);	//所属项目
		}
		
		array.PushBack(object, allocator);
	}

	if (array.Empty())
	{
		return SYS_MC_DATA_DROPED;
	}

	root.AddMember("data", array, allocator);

	StringBuffer buffer;
	Writer<StringBuffer> writer(buffer);
	root.Accept(writer);
	strJsonMsg = buffer.GetString();

	return SYS_ERR_SUCCESS;
}

int SendMsgToMq::PackCustVisitLogJsonMsg(stuRetMsgRoot &stuMsgRoot, vecstCustVisitLogTabList &vecList, string &strJsonMsg)
{
	Document document;
	Document::AllocatorType& allocator = document.GetAllocator();

	Value root(kObjectType);
	Value array(kArrayType);

	root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
	root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
	root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
	root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	long lCommunityId;
	string changeTime = publicFuc::getCurrentTime();
	for (vecstCustVisitLogTabList::iterator it = vecList.begin(); it != vecList.end(); ++it)
	{
		lCommunityId = ::atoi(it->communityId.c_str());
		if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,0, lCommunityId))
		{
			LOG_DEBUG("community_id=[%d] accessId=[%s] not in vecCommunityIdList, continue...", lCommunityId, it->custVisitId.c_str());
			continue;
		}

		//查询虚拟组织机构id
		GetVirtualOrganId(lCommunityId, stuMsgRoot.iMsgOrganId);

		Value object(kObjectType);
		object.AddMember("changeTime", changeTime.c_str(), allocator);			//更新时间
		if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
			(stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
		{
			object.AddMember("custVisitId", it->custVisitId.c_str(), allocator);	// 访问信息ID
			object.AddMember("custId", it->custId.c_str(), allocator);	// 客户ID
			object.AddMember("custName", it->custName.c_str(), allocator);	// 访客姓名
			object.AddMember("custPhone", it->custPhone.c_str(), allocator);	// 访客手机号码
			object.AddMember("cardType", it->cardType.c_str(), allocator);	// 访客证件类型
			object.AddMember("cardNbr", it->cardNbr.c_str(), allocator);	// 访客证件号码
			object.AddMember("visitCustId", it->visitCustId.c_str(), allocator);	// 访问客户ID
			object.AddMember("visitCustName", it->visitCustName.c_str(), allocator);	// 访问客户姓名
			object.AddMember("visitPersonType", it->visitPersonType.c_str(), allocator);	// 访问客户性质:1-个人客户2-企业客户
			object.AddMember("visitCustPhone", it->visitCustPhone.c_str(), allocator);	// 访问客户手机号
			object.AddMember("visitHouseId", it->visitHouseId.c_str(), allocator);	// 访问房间号
			object.AddMember("visitBeginTime", it->visitBeginTime.c_str(), allocator);	// 访问开始时间
			object.AddMember("visitEndTime", it->visitEndTime.c_str(), allocator);	// 访问结束时间
			object.AddMember("crtTime", it->crtTime.c_str(), allocator);	// COMMENT
			object.AddMember("visitNote", it->visitNote.c_str(), allocator);	// 来访事宜
			object.AddMember("visitDesc", it->visitDesc.c_str(), allocator);	// 备注
			object.AddMember("leaveTime", it->leaveTime.c_str(), allocator);	// 离场时间
			object.AddMember("communityId", it->communityId.c_str(), allocator);	// 小区ID
			object.AddMember("carId", it->carId.c_str(), allocator);	// 访客车辆id
			object.AddMember("carNbr", it->carNbr.c_str(), allocator);	// 访客车辆号码
			object.AddMember("carBrand", it->carBrand.c_str(), allocator);	// 访客车辆品牌
			object.AddMember("carColor", it->carColor.c_str(), allocator);	// 访客车辆颜色
			object.AddMember("markInUserId", it->markInUserId.c_str(), allocator);	// 进入登记人(员工ID)
			object.AddMember("markOutUserId", it->markOutUserId.c_str(), allocator);	// 离开登记人(员工ID)
			object.AddMember("bookTime", it->bookTime.c_str(), allocator);	// 预约访问时间
			object.AddMember("doorIds", it->doorIds.c_str(), allocator);	// 门禁ID中间逗号分割
			object.AddMember("totalNum", it->totalNum.c_str(), allocator);	// 访客可通行次数
			object.AddMember("facePath", it->facePath.c_str(), allocator);	// 人脸头像地址

			std::string strTemp;
			if(false == it->facePath.empty())
			{
				strTemp = "replaceimg->" + it->facePath + "<-replaceimg";
			}
			object.AddMember("faceContent", strTemp.c_str(), allocator);	// 人脸头像地址
		}
		else
		{
			object.AddMember("custVisitId", it->custVisitId.c_str(), allocator); // 访问信息ID
			object.AddMember("custId", it->custId.c_str(), allocator); // 客户ID
			object.AddMember("communityId", it->communityId.c_str(), allocator); // 小区ID
			object.AddMember("carId", it->carId.c_str(), allocator); // 访客车辆id
		}

		array.PushBack(object, allocator);
	}

	if (array.Empty())
	{
		return SYS_MC_DATA_DROPED;
	}

	root.AddMember("data", array, allocator);

	StringBuffer buffer;
	Writer<StringBuffer> writer(buffer);
	root.Accept(writer);
	strJsonMsg = buffer.GetString();

	return SYS_ERR_SUCCESS;
}


// POST73-岗位信息
int SendMsgToMq::PackPostJsonMsg(stuRetMsgRoot& stuMsgRoot, vecPostList& vecList, string& strJsonMsg)
{
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecPostList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,it->organ_id, 0))
        {
            LOG_DEBUG("organ_id=[%d] post_id=[%d] not in vecOrganIdList, continue...", it->organ_id, it->post_id);
            continue;
        }

		// 组织机构id
		stuMsgRoot.iMsgOrganId = it->organ_id;
		
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {

			object.AddMember("postId", it->post_id, allocator);					//岗位Id
			object.AddMember("organId", it->organ_id, allocator);				//组织机构Id
			object.AddMember("postName", it->post_name.c_str(), allocator);		//岗位名称
			object.AddMember("postCode", it->post_code.c_str(), allocator);		//岗位编码
			object.AddMember("parentPostId", it->parent_post_id, allocator);	//上级岗位/岗位大类
			object.AddMember("postType", it->post_type, allocator);				//岗位类型
			object.AddMember("responsibilities", it->responsibilities.c_str(), allocator);	//岗位职责
			object.AddMember("level", it->level, allocator);								//岗位级别
			object.AddMember("postDesc", it->post_desc.c_str(), allocator);					//岗位概述
			object.AddMember("status", it->status, allocator);								//岗位状态 0禁用 1启用 
			object.AddMember("createTime", it->create_time.c_str(), allocator);				//创建时间
			object.AddMember("updateTime", it->update_time.c_str(), allocator);				//修改时间
			object.AddMember("changeTime", changeTime.c_str(), allocator);					//更新时间
        }
        else
        {
			object.AddMember("postId", it->post_id, allocator);						//岗位Id
			object.AddMember("organId", it->organ_id, allocator);					//组织机构Id
			object.AddMember("changeTime", changeTime.c_str(), allocator);			//更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

	return SYS_ERR_SUCCESS;

}

// POST74-人员与岗位关系
int SendMsgToMq::PackUserPostRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecUserPostRelList& vecList, string& strJsonMsg)
{
	int nRet = 0;
    servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecUserPostRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
    	//根据post_id查询对应的organ_id
		long organId = 0;
		nRet = sdb.getOrganIdByPostId(DB_NUM0,it->post_id,organId);
		if (SYS_ERR_SUCCESS != nRet)
		{
			LOG_ERROR("get organId fail nRet=[%d]",nRet);
			return nRet;
		}

		// organId值无效，不推送
		if (organId <= 0)
		{
			LOG_DEBUG("get organId=[%ld]",organId);
			continue;		
		}
		
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,organId, 0))
        {
            LOG_DEBUG("organ_id=[%d] rel_id=[%d] not in vecOrganIdList, continue...", organId, it->rel_id);
            continue;
        }

		//组织机构id
		stuMsgRoot.iMsgOrganId = organId;
		
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {			
  			object.AddMember("relId", it->rel_id, allocator);			//关系Id
  			object.AddMember("userId", it->user_id, allocator);			//用户Id
  			object.AddMember("postId", it->post_id, allocator);			//岗位id
			object.AddMember("createTime", it->create_time.c_str(), allocator);	//创建时间
			object.AddMember("changeTime", changeTime.c_str(), allocator);		//更新时间
						
        }
        else
        {
			object.AddMember("relId", it->rel_id, allocator);					//关系Id
			object.AddMember("changeTime", changeTime.c_str(), allocator);		//更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

	return SYS_ERR_SUCCESS;

}

// 75-设备属性与组织机构关系表
int SendMsgToMq::PackEquipmentAttrOrganRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentAttrOrganRelList& vecList, string& strJsonMsg)
{
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecEquipmentAttrOrganRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
    	long organ_id = ::atoll(it->organ_id.c_str());
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,organ_id, 0))
        {
            LOG_DEBUG("organ_id=[%ld] not in vecOrganIdList, continue...", organ_id);
            continue;
        }

		// 组织机构id
		stuMsgRoot.iMsgOrganId = organ_id;
		
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
			object.AddMember("equipmentAttrOrganRelId", it->equipment_attr_organ_rel_id.c_str(), allocator);
			object.AddMember("equipmentId", it->equipment_id.c_str(), allocator);
			object.AddMember("equipmentAttrId", it->equipment_attr_id.c_str(), allocator);
			object.AddMember("organId", it->organ_id.c_str(), allocator);
			object.AddMember("crtTime", it->crt_time.c_str(), allocator);
			object.AddMember("equipmentAttrSrcType", it->equipment_attr_src_type.c_str(), allocator); //1为巡检,2为保养,3巡检保养都适用
			//object.AddMember("checkType", it->check_type.c_str(), allocator);			//废弃
			object.AddMember("communityType", it->community_type.c_str(), allocator);	//适用业态,多个业态中间以逗号分隔
			object.AddMember("defaultVal", it->default_val.c_str(), allocator);		    //属性默认值
			object.AddMember("defaultFlag", it->default_flag.c_str(), allocator);		//是否默认1默认0不默认
			object.AddMember("equipmentName", it->equipment_name.c_str(), allocator);	//设备名称
			object.AddMember("equipmentAttrName", it->equipment_attr_name.c_str(), allocator); //属性名称
			object.AddMember("organName", it->organ_name.c_str(), allocator);					//组织机构名称
			object.AddMember("equipmentAttrType", it->equipment_attr_type.c_str(), allocator);  //属性类型
			object.AddMember("export", it->str_export.c_str(), allocator);						    //0不可导 1 可导出
			object.AddMember("changeTime", changeTime.c_str(), allocator);						//更新时间		
        }
        else
        {
			object.AddMember("equipmentAttrOrganRelId", it->equipment_attr_organ_rel_id.c_str(), allocator);
			object.AddMember("organId", it->organ_id.c_str(), allocator);
			object.AddMember("changeTime", changeTime.c_str(), allocator);			//更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

	return SYS_ERR_SUCCESS;
}

// 76-设备类型与组织机构关系
int SendMsgToMq::PackEquipmentOrganRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentOrganRelList& vecList, string& strJsonMsg)
{
	servicedb sdb(DB_NUM0, false);
    Document document;
    Document::AllocatorType& allocator = document.GetAllocator();

    Value root(kObjectType);
    Value array(kArrayType);

    root.AddMember("baseCode", stuMsgRoot.strBaseCode.c_str(), allocator);
    root.AddMember("dataArea", stuMsgRoot.strDataArea.c_str(), allocator);
    root.AddMember("changeID", stuMsgRoot.strChangeID.c_str(), allocator);
    root.AddMember("changeType", stuMsgRoot.strChangeType.c_str(), allocator);
	objectCommAddMember(root, allocator);
	
	//获取当前系统时间
	string changeTime = publicFuc::getCurrentTime();
    for (vecEquipmentOrganRelList::iterator it = vecList.begin(); it != vecList.end(); ++it)
    {
    	long organ_id = ::atoll(it->organ_id.c_str());
        if (!SubscribeAuth::getInstance()->authByOpts(stuMsgRoot.strDataArea,stuMsgRoot.strBaseCode,organ_id, 0))
        {
            LOG_DEBUG("organ_id=[%ld] not in vecOrganIdList, continue...", organ_id);
            continue;
        }

		// 组织机构id
		stuMsgRoot.iMsgOrganId = organ_id;
		
        Value object(kObjectType);
        if ((stuMsgRoot.strChangeType.compare(CHANGE_TYPE_ADD) == 0) ||
            (stuMsgRoot.strChangeType.compare(CHANGE_TYPE_UPD) == 0))
        {
			object.AddMember("equipmentOrganRelId", it->equipment_organ_rel_id.c_str(), allocator);
			object.AddMember("equipmentId", it->equipment_id.c_str(), allocator);
			object.AddMember("organId", it->organ_id.c_str(), allocator);
			object.AddMember("crtTime", it->crt_time.c_str(), allocator);
			object.AddMember("organName", it->organ_name.c_str(), allocator);			//组织机构名称
			object.AddMember("equipmentName", it->equipment_name.c_str(), allocator);	//设备名称
			object.AddMember("upNodeId", it->up_node_id.c_str(), allocator);			//上级节点id，物业下第一级节点，up_node_id为-1
			object.AddMember("upNodeName", it->up_node_name.c_str(), allocator);		//上级节点名称',
			object.AddMember("equipmentCodeType", it->equipment_code_type.c_str(), allocator);	//设备管控类别
			object.AddMember("equipmentIds", it->equipment_ids.c_str(), allocator);				//上级及本级equipment_id拼成的字符串
			object.AddMember("equipmentNames", it->equipment_names.c_str(), allocator);			//当前节点全名称
			object.AddMember("copyEquipmentId", it->copy_equipment_id.c_str(), allocator);		//复制来源设备类型id
			object.AddMember("changeTime", changeTime.c_str(), allocator);						//更新时间
        }
        else
        {
			object.AddMember("equipmentOrganRelId", it->equipment_organ_rel_id.c_str(), allocator);
			object.AddMember("organId", it->organ_id.c_str(), allocator);
			object.AddMember("changeTime", changeTime.c_str(), allocator);			//更新时间
        }

        array.PushBack(object, allocator);
    }

    if (array.Empty())
    {
        return SYS_MC_DATA_DROPED;
    }

    root.AddMember("data", array, allocator);

    StringBuffer buffer;
    Writer<StringBuffer> writer(buffer);
    root.Accept(writer);
    strJsonMsg = buffer.GetString();

	return SYS_ERR_SUCCESS;
}

// Json报文组装函数end


