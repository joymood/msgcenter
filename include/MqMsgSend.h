/********************************************
 **  模块名称：MqMsgSend.h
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

#ifndef __MQMSG_SEND_H__
#define __MQMSG_SEND_H__

#include <stdio.h>
#include "thread.h"
#include "pool.h"
#include "MySQLDBPool.h"
#include "datatypes.h"
#include "msg.h"
#include "msg_table.h"
#include "DefaultMQProducer.h"

#include "document.h"
#include "stringbuffer.h"
#include "writer.h"
#include "log.h"
#include "SendResult.h"

using namespace std;
using namespace rocketmq;
using namespace rapidjson;
using namespace multidb;

extern char g_BWPicPrefix[128];

typedef Pool<Msg*, true> MsgQueue; // 消息池


class IdMessageQueueSelector : public MessageQueueSelector
{
public:
	MQMessageQueue select(const std::vector<MQMessageQueue>& mqs, const MQMessage& msg, void* arg)
    {
		long *id = (long *)arg;	
		int value  = 0;
		
		if(mqs.size() > 0)
		{
			value = *id % mqs.size();
		}

		//下面语句抛出异常，最外层会捕获
		return mqs.at(value);
    }
};

class SampleSendCallback : public SendCallback
{
    public:
        SampleSendCallback()
        {
        }

        virtual ~SampleSendCallback()
        {
        }

        // 成功回调方法
        void onSuccess(SendResult& sendResult)
        {
            LOG_DEBUG("SUCC: [%d]", sendResult.getSendStatus());
        }
        // 失败回调方法
        void onException(MQException& e)
        {
            LOG_ERROR("FAIL: send Mq msg return msg fail, exception=[%s]", e.what());
        }
};

class SendMsgToMq
{
    public:
        SendMsgToMq(const string& strNameServer, const string& strGroup, const string& strSendInstance, const bool saveMsgSwitch,const bool bEnableSelect, const std::string logTopic);
        ~SendMsgToMq();

        int init();

        // 业务处理入口函数
        int Do_MqMsg_Send(Msg *pMsg,const string& baseCode="");

		// 获取虚拟组织机构id
		int GetVirtualOrganId(const long iCommunityId, long& iVirtualOrganId);

		// 发送Json报文到MQ中
        int SendJsonMsgToMq(const string& strBaseCode, const string& strDataArea, long msgOrganId, const string& strJsonMsg);
        int SendMsgLogToMq(const string& msgId, const string& baseCode, const string& tag, long msgOrganId, const string& msgBody);
	private:

		// 释放资源函数
		void destory();

		
        // 组织机构类型转换
        int ChgOrgTypeMap(const int iOrgType, string &strOrgType);
        // 转换四格内部房屋状态(定义表profession_type)到外部房屋状态(接口文档2.4房屋状态定义)
        int ChgHouseStatusMap(const int masterStatus, int &iHouseStatus);
        // 转换四格内部房屋类型(定义表profession_type)到外部房屋类型(接口文档2.5房屋类型定义)
        int ChgHouseTypeMap(const int masterType, int &iHouseType);

		
        // 子业务处理函数begin
        // 组织机构
        int Do_Organ_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 项目信息
        int Do_Community_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 项目位置
        int Do_Position_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 项目区域
        int Do_Area_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 楼栋信息
        int Do_Build_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 单元信息
        int Do_Unit_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 房屋信息
        int Do_House_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 用户信息
        int Do_User_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 客户信息
        int Do_Customer_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 房屋客户关系信息
        int Do_Relation_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 车场信息
        int Do_CarParking_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备设施信息
        int Do_Equipment_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 组织机构和项目关系
        int Do_OrgComRel_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 自定义区域信息
        int Do_CustAreaRel_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 车位信息
        int Do_CarPlace_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 客户房屋车位关系信息
        int Do_CustCarRel_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 职位信息表
        int Do_JobTitle_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // TODO用户信息
        // 道闸信息
        int Do_ParkingEquip_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 道闸与月卡授权
        int Do_ParkingEquipAuth_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 业主停车卡关系
        int Do_BillOwnerParkingCardRel_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 月卡定义信息
        int Do_BillParkingCardDef_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备类型信息
        int Do_TbUhomeEquipment_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备属性
        int Do_TbUhomeEquipmentAttr_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备属性值
        int Do_TbUhomeEquipmentAttrVal_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备实例信息
        int Do_TbUhomeEquipmentInst_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备实例属性
        int Do_TbUhomeEquipmentInstAttr_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备实例关系信息
        int Do_EquipmentInstRel_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 门禁
        int Do_TbUhomeDoor_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 门禁授权
        int Do_TbUhomeUserAccess_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 管家与区域关系
        int Do_TbUhomeUserAreaRel_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 车辆信息
        int Do_TbUhomeCarInfo_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 客户与电梯门禁关系todo
        // 员工与电梯关系todo
        // 员工与门禁关系todo
        // 车场区域
        int Do_TbUhomePlaceArea_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 车道
        int Do_ParkingLane_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 出入口
        int Do_ParkingDoor_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备属性与属性值关系
        int Do_TbUhomeEquipAttrValRel_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备与属性关系
        int Do_TbUhomeEquipAttrRel_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 停车卡信息
        int Do_BillParkingCard_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 卡类型授权信息
        int Do_ParkingCardTypeAuth_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 岗亭信息
        int Do_ParkingSentry_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备数据明细采集属性
        int Do_EquipTemplateAttr_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
        // 设备阀值采集属性
        int Do_EquipThresholdAttr_Send(Msg *pMsg, stuRetMsgRoot& stuMsgRoot);
		// 月卡类型车位关系
		int Do_CardTypeParkingRel_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot);
		// 楼层表
		int Do_TbUhomeFloor_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot);
		// 租赁逻辑资源表
		int Do_ResLease_Send(Msg *pMsg, stuRetMsgRoot& sRetMsgRoot);
        // 组织机构项目关系--新增位置信息
        int Do_OrgComRel_Position_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
        // 账目信息表
        int Do_AcctItemType_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
        // 费用科目组信息
        int Do_FeeGroupType_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
        // 费用科目表
        int Do_FeeItemType_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
        // 账目类型与费用科目关系
        int Do_BillAcctFeeItem_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
        // 省市区字典表
        int Do_TbUhomeRegion_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
        // 黑白名单
        int Do_PersonBlackWhite_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
        // 土地
        int Do_Blank_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		// 公共区域
        int Do_PubArea_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		// 场地资源
        int Do_Field_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		// 广告位资源
        int Do_Billboard_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		//
		int Do_Door_Admin_User_Access_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		//
		int Do_Door_User_Access_Full_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		//
		int Do_Cust_Visit_Log_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);

		// 岗位信息
        int Do_Post_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		// 人员与岗位关系
        int Do_UserPostRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);

		// 设备属性与组织机构关系表
        int Do_EquipmentAttrOrganRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		// 设备类型与组织机构关系
        int Do_EquipmentOrganRel_Send(Msg *pMsg, stuRetMsgRoot &sRetMsgRoot);
		
        // 子业务处理函数end
		


        // 组装子业务Json报文begin
        // 10-组织机构Json报文
        int PackOrganJsonMsg(stuRetMsgRoot& stuMsgRoot, vecOrganList& vecList, string& retJsonMsg);
        // 11-项目信息Json报文
        int PackCommunityJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeCommList& vecList, string& retJsonMsg);
        // 12-项目位置Json报文
        int PackPositionJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeCommPosiList& vecList, string& retJsonMsg);
        // 13-项目区域Json报文
        int PackAreaJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeAreaList& vecList, string& retJsonMsg);
        // 14-楼栋信息Json报文
        int PackBuildJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeBuildList& vecList, string& retJsonMsg);
        // 15-单元信息Json报文
        int PackUnitJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeBuildUnitList& vecList, string& retJsonMsg);
        // 16-房屋信息Json报文
        int PackHouseJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeHouseList& vecList, string& retJsonMsg);
        // 17-员工信息Json报文
        int PackUserJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeAdminUserList& vecList, string& retJsonMsg);
        // 18-客户信息Json报文
        int PackCustomerJsonMsg(stuRetMsgRoot& stuMsgRoot, vecCustomerList& vecList, string& retJsonMsg);
        // 19-客户与房屋关系Json报文
        int PackRelationJsonMsg(stuRetMsgRoot& stuMsgRoot, vecCustHouseList& vecList, string& retJsonMsg);
        // 20-车场信息Json报文
        int PackCarParkJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingPlaceInfList& vecList, string& retJsonMsg);
        // 21-设备设施Json报文
        int PackEquipmentJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipMentInfoList& vecList, string& retJsonMsg);
        // 11-项目和组织机构关系报文(报文格式同11)
        int PackOrgComRelMsg(stuRetMsgRoot& stuMsgRoot, vecOrganComRelList& vecList, string& retJsonMsg);
        // 22-自定义区域Json报文
        int PackCustAreaRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecOrganAreaRelList &vecList, string& retJsonMsg);
        // 23-车位Json报文
        int PackCarPlaceJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingTabList &vecList, string& retJsonMsg);
        // 24-客户房屋车位关系Json报文
        int PackCustCarRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecCustCarRelList &vecList, string& retJsonMsg);
        // 25-职位信息表
        int PackJobTitleJsonMsg(stuRetMsgRoot& stuMsgRoot, vecJobTitleList &vecList, string& retJsonMsg);
        // 26-用户信息
        // 27-道闸信息
        int PackParkingEquipJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingEquipmentList &vecList, string& retJsonMsg);
        // 28-道闸与月卡授权
        int PackParkingEquipAuthJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingEquipAuthList &vecList, string& retJsonMsg);
        // 29-业主停车卡关系
        int PackBillOwnerParkingCardRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillOwnerParkingCardRelList &vecList, string& retJsonMsg);
        // 30-月卡定义信息
        int PackBillParkingCardDefJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillParkingCardDefList &vecList, string& retJsonMsg);
        // 31-设备类型信息
        int PackTbUhomeEquipmentJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentList &vecList, string& retJsonMsg);
        // 32-设备属性
        int PackTbUhomeEquipmentAttrJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentAttrList &vecList, string& retJsonMsg);
        // 33-设备属性值
        int PackTbUhomeEquipmentAttrValJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentAttrValList &vecList, string& retJsonMsg);
        // 34-设备实例信息
        int PackTbUhomeEquipmentInstJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentInstList &vecList, string& retJsonMsg);
        // 35-设备实例属性
        int PackTbUhomeEquipmentInstAttrJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentInstAttrList &vecList, string& retJsonMsg);
        // 36-设备实例关系信息
        int PackEquipmentInstRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentInstRelList &vecList, string& retJsonMsg);
        // 37-门禁
        int PackTbUhomeDoorJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeDoorList &vecList, string& retJsonMsg);
        // 38-门禁授权
        int PackTbUhomeUserAccessJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeUserAccessList &vecList, string& retJsonMsg);
        // 39-管家与区域关系
        int PackTbUhomeUserAreaRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeUserAreaRelList &vecList, string& retJsonMsg);
        // 40-车辆信息
        int PackTbUhomeCarInfoJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeCarInfoList &vecList, string& retJsonMsg);
        // 41-客户与电梯门禁关系
        // 42-员工与电梯关系
        // 43-员工与门禁关系
        // 44-车场区域
        int PackTbUhomePlaceAreaJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomePlaceAreaList &vecList, string& retJsonMsg);
        // 45-车道
        int PackParkingLaneJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingLaneList &vecList, string& retJsonMsg);
        // 46-出入口
        int PackParkingDoorJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingDoorList &vecList, string& retJsonMsg);
        // 47-设备属性与属性值关系
        int PackTbUhomeEquipAttrValRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentAttrValRelList &vecList, string& retJsonMsg);
        // 48-设备与属性关系
        int PackTbUhomeEquipAttrRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeEquipmentAttrRelList &vecList, string& retJsonMsg);
        // 49-停车卡
        int PackBillParkingCardJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillParkingCardList &vecList, string& retJsonMsg);
        // 50-卡类型授权信息
        int PackParkingCardTypeAuthJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingCardTypeAuthList &vecList, string& retJsonMsg);
        // 51-岗亭信息
        int PackParkingSentryJsonMsg(stuRetMsgRoot& stuMsgRoot, vecParkingSentryList &vecList, string& retJsonMsg);
        // 52-设备数据采集明细属性
        int PackEquipTemplateAttrJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentDtTemplateDetailAttrList &vecList, string& retJsonMsg);
        // 53-设备阀值采集明细属性
        int PackEquipThresholdAttrJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentThresHoldAttrList &vecList, string& retJsonMsg);
		// 54-月卡类型车位关系表	parking_card_type_parking_rel
		int PackCardTypeParkingRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecCardTypeParkingRelList &vecList, string& retJsonMsg);
		// 55-楼层表tb_uhome_floor
		int PackTbUhomeFloorJsonMsg(stuRetMsgRoot& stuMsgRoot, vecStuTbUhomeFloorList &vecList, string& retJsonMsg);
		// 56-租赁逻辑资源表res_lese
		int PackResLeaseJsonMsg(stuRetMsgRoot& stuMsgRoot, vecStuResLeaseList &vecList, string& retJsonMsg);
        // 12-项目机构关系--新增项目位置
        int PackOrgComRelPositionMsg(stuRetMsgRoot& sRetMsgRoot, vecTbUhomeCommPosiList& vecList, string& strJsonMsg);
        // 60-账目信息
        int PackAcctItemTypeJsonMsg(stuRetMsgRoot& stuMsgRoot, vecAcctItemTypeList& vecList, string& strJsonMsg);
        // 61-费用科目组信息
        int PackFeeGroupTypeJsonMsg(stuRetMsgRoot& stuMsgRoot, vecFeeGroupTypeList& vecList, string& strJsonMsg);
        // 62-费用科目
        int PackFeeItemTypeJsonMsg(stuRetMsgRoot& stuMsgRoot, vecFeeItemTypeList& vecList, string& strJsonMsg);
        // 63-账目类型与费用科目
        int PackBillAcctFeeItemJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillAcctFeeItemList& vecList, string& strJsonMsg);
        // 64-省市区字典表
        int PackTbUhomeRegionJsonMsg(stuRetMsgRoot& stuMsgRoot, vecTbUhomeRegionList& vecList, string& strJsonMsg);
        // 65-黑白名单
        int PackPersonBlackWhiteJsonMsg(stuRetMsgRoot& stuMsgRoot, vecPersonBlackWhiteList& vecList, string& strJsonMsg);
        // 66-土地
        int PackBlankJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBlankList& vecList, string& strJsonMsg);
		// 67-公共区域
        int PackPubAreaJsonMsg(stuRetMsgRoot& stuMsgRoot, vecPubAreaList& vecList, string& strJsonMsg);
		// 68-场地资源
        int PackFieldJsonMsg(stuRetMsgRoot& stuMsgRoot, vecFieldList& vecList, string& strJsonMsg);
		// 69-广告位资源
        int PackBillboardJsonMsg(stuRetMsgRoot& stuMsgRoot, vecBillboardList& vecList, string& strJsonMsg);
		// MenJin70-员工授权
		int PackDoorAdminUserAccessJsonMsg(stuRetMsgRoot& stuMsgRoot, vecDoorAdminUserAccessTabList &vecList, string& strJsonMsg);
		// MenJin71-客户门禁授权全量表
		int PackDoorUserAccessFullJsonMsg(stuRetMsgRoot& stuMsgRoot, vecDoorUserAccessFullTabList &vecList, string& strJsonMsg);
		// MenJin72-访客门禁关系
		int PackCustVisitLogJsonMsg(stuRetMsgRoot& stuMsgRoot, vecstCustVisitLogTabList &vecList, string& strJsonMsg);
		// POST73-岗位信息
        int PackPostJsonMsg(stuRetMsgRoot& stuMsgRoot, vecPostList& vecList, string& strJsonMsg);
		// POST74-人员与岗位关系
        int PackUserPostRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecUserPostRelList& vecList, string& strJsonMsg);
		// 75-设备属性与组织机构关系表
        int PackEquipmentAttrOrganRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentAttrOrganRelList& vecList, string& strJsonMsg);
		// 76-设备类型与组织机构关系
        int PackEquipmentOrganRelJsonMsg(stuRetMsgRoot& stuMsgRoot, vecEquipmentOrganRelList& vecList, string& strJsonMsg);
		// 组装子业务Json报文end

		//保存消息
		int SaveMessage(const string& msgId, const string& baseCode, const string& tag, const string& msgBody);

    private:
        DefaultMQProducer *m_producer; // MQ生产者
        //MsgQueue  &m_sndQueue;         // 发送消息队列
        string m_sendNmService;        // MQ生产者nameserver
        string m_sendInstance;         // MQ生产者实例名
        string m_sendGroup;            // MQ生产者group
        bool m_saveMsgSwitch;		 //保存消息开关

		bool m_bEnableSelect;		 //开启队列选择开关
        IdMessageQueueSelector *m_selector; //消息队列选择器
        std::string m_logTopic;         // log日志topic
};

#endif

