/********************************************
 **  模块名称：msgdealer.h
 **  模块功能: 消息处理，根据命令集进行消息转换（protobuf报文解析)
 **  模块简述:
 **  编 写 人: lzw978
 **  日    期: 2017.07.25
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/
#ifndef __GENERAL_NAME_SERVER_MSGDEALER_H__
#define __GENERAL_NAME_SERVER_MSGDEALER_H__

#include <set>
#include "thread.h"
#include "pool.h"
#include "datatypes.h"
#include "msg.h"
#include "msg_table.h"
#include "EntryProtocol.pb.h"
#include "MqMsgSend.h"

using namespace com;
using namespace alibaba;
using namespace otter;
using namespace canal;
using namespace protocol;

typedef Pool<Msg*, true> MsgQueue;


class MsgDealer
{
    public:
        MsgDealer(SendMsgToMq *sendHandler);
        ~MsgDealer();

		// 消息处理 [走配置的数据分域]
		int dealConfigArea(const string &tablename,::com::alibaba::otter::canal::protocol::Entry &entryMsg);
		
		// 消息处理入口函数
		int processMsg(Msg *pReqMsg);
	private:
        // 查询是id否在集合中(存在返回true,否则返回false)
        //bool FindIdInVector(vecIDList& vecToFind, long iId);

        // 解析afterColumn数据存放到列表数据结构中(适用于新增和更新)
		void parseAfterColumnData(RowChange &rowChgBody, TableData &tableData, const std::set<std::string> &setListenFeild = std::set<std::string>() );

        // 解析beforeColumn数据存放到列表数据结构中(适用于删除)
        void parseBeforeColumnData(RowChange &rowChgBody, TableData &tableData);

        // 业务处理
        // 10-组织机构表
        int Do_Organ_Add_Upd(const string& strMsg, const int iCmdId);     // 新增/更新组织机构
        int Do_Organ_Del(const string& strMsg, const int iCmdId);         // 删除组织机构

        // 11-项目信息表
        int Do_Community_Add_Upd(const string& strMsg, const int iCmdId); // 新增/更新项目信息
        int Do_Community_Del(const string& strMsg, const int iCmdId);     // 删除项目信息

        // 12-项目位置表
        int Do_Position_Add_Upd(const string& strMsg, const int iCmdId);  // 新增/更新项目位置
        int Do_Position_Del(const string& strMsg, const int iCmdId);      // 删除项目位置

        // 13-项目区域表
        int Do_Area_Add_Upd(const string& strMsg, const int iCmdId);      // 新增/更新项目区域
        int Do_Area_Del(const string& strMsg, const int iCmdId);          // 删除项目区域

        // 14-楼栋信息表
        int Do_Build_Add_Upd(const string& strMsg, const int iCmdId);     // 新增/更新楼栋信息
        int Do_Build_Del(const string& strMsg, const int iCmdId);         // 删除楼栋信息

        // 15-单元信息表
        int Do_Unit_Add_Upd(const string& strMsg, const int iCmdId);      // 新增/更新单元信息
        int Do_Unit_Del(const string& strMsg, const int iCmdId);          // 删除单元信息

        // 16-房屋信息表
        int Do_House_Add_Upd(const string& strMsg, const int iCmdId);     // 新增/更新房屋信息
        int Do_House_Del(const string& strMsg, const int iCmdId);         // 删除房屋信息

        // 17-员工信息表
        int Do_User_Add_Upd(const string& strMsg, const int iCmdId);      // 新增/更新员工信息
        int Do_User_Del(const string& strMsg, const int iCmdId);          // 删除员工信息

        // 18-客户信息表
        int Do_Customer_Add_Upd(const string& strMsg, const int iCmdId);  // 新增/更新客户信息
        int Do_Customer_Del(const string& strMsg, const int iCmdId);      // 删除客户信息

        // 19-客户与房屋关系表
        int Do_Relation_Add_Upd(const string& strMsg, const int iCmdId);  // 新增/更新客户与房屋关系
        int Do_Relation_Del(const string& strMsg, const int iCmdId);      // 删除客户与房屋关系

        // 20-车场信息表
        int Do_CarParking_Add_Upd(const string& strMsg, const int iCmdId); // 新增/更新车场信息
        int Do_CarParking_Del(const string& strMsg, const int iCmdId);     // 删除车场信息

        // 21-设备设施表
        int Do_Equipment_Add_Upd(const string& strMsg, const int iCmdId);  // 新增/更新设备设施信息
        int Do_Equipment_Del(const string& strMsg, const int iCmdId);      // 删除设备设施信息

        // 11-项目和组织机构表
        int Do_OrgComRel_Add_Upd(const string& strMsg, const int iCmdId);  // 新增/更新项目和组织机构关系
        int Do_OrgComRel_Del(const string& strMsg, const int iCmdId);      // 删除项目和组织机构关系

        // 12-项目位置
        int Do_OrgComRel_Add_Position(const string& strMsg);  // 新增项目和组织机构关系触发项目位置
        
        // 22-自定义区域信息
        int Do_OrganAreaRel_Add_Upd(const string& strMsg, const int iCmdId); // 新增/更新自定义区域信息
        int Do_OrganAreaRel_Del(const string& strMsg, const int iCmdId);     // 删除自定义区域信息

        // 23-车位信息
        int Do_CarPlace_Add_Upd(const string& strMsg, const int iCmdId);     // 新增/更新车位信息
        int Do_CarPlace_Del(const string& strMsg, const int iCmdId);         // 删除车位信息

        // 24-客户房屋车位关系
        int Do_CustCarRel_Add_Upd(const string& strMsg, const int iCmdId);   // 新增/更新客户房屋车位关系
        int Do_CustCarRel_Del(const string& strMsg, const int iCmdId);       // 删除客户房屋车位关系

        // 25-职位信息表
        int Do_JobTitle_Add_Upd(const string& strMsg, const int iCmdId);     // 新增/更新职位信息表
        int Do_JobTitle_Del(const string& strMsg, const int iCmdId);         // 删除职位信息表
        
        // TODO 26-用户信息
        // 27-道闸信息
        int Do_ParkingEquipment_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_ParkingEquipment_Del(const string& strMsg, const int iCmdId);

        // 28-道闸与月卡授权
        int Do_ParkingEquipAuth_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_ParkingEquipAuth_Del(const string& strMsg, const int iCmdId);

        // 29-业主停车卡关系
        int Do_BillOwnerParkingCardRel_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_BillOwnerParkingCardRel_Del(const string& strMsg, const int iCmdId);

        // 30-月卡定义信息
        int Do_BillParkingCardDef_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_BillParkingCardDef_Del(const string& strMsg, const int iCmdId);

        // 31-设备类型信息
        int Do_TbUhomeEquipment_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeEquipment_Del(const string& strMsg, const int iCmdId);

        // 32-设备属性
        int Do_TbUhomeEquipmentAttr_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeEquipmentAttr_Del(const string& strMsg, const int iCmdId);

        // 33-设备属性值
        int Do_TbUhomeEquipmentAttrVal_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeEquipmentAttrVal_Del(const string& strMsg, const int iCmdId);

        // 34-设备实例信息
        int Do_TbUhomeEquipmentInst_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeEquipmentInst_Del(const string& strMsg, const int iCmdId);

        // 35-设备实例属性
        int Do_TbUhomeEquipInstAttr_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeEquipInstAttr_Del(const string& strMsg, const int iCmdId);

        // 36-设备实例关系信息
        int Do_EquipmentInstRel_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_EquipmentInstRel_Del(const string& strMsg, const int iCmdId);

        // 37-门禁
        int Do_TbUhomeDoor_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeDoor_Del(const string& strMsg, const int iCmdId);

        // 38-门禁授权
        int Do_TbUhomeUserAccess_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeUserAccess_Del(const string& strMsg, const int iCmdId);

        // 39-管家与区域关系
        int Do_TbUhomeUserAreaRel_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeUserAreaRel_Del(const string& strMsg, const int iCmdId);

        // 40-车辆信息
        int Do_TbUhomeCarInfo_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeCarInfo_Del(const string& strMsg, const int iCmdId);

        // 41-客户与电梯门禁关系
        // 42-员工与电梯关系
        // 43-员工与门禁关系

        // 44-车场区域
        int Do_TbUhomePlaceArea_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomePlaceArea_Del(const string& strMsg, const int iCmdId);
        // 45-车道
        int Do_ParkingLane_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_ParkingLane_Del(const string& strMsg, const int iCmdId);
        // 46-出入口
        int Do_ParkingDoor_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_ParkingDoor_Del(const string& strMsg, const int iCmdId);
        // 47-设备属性与属性值关系
        int Do_TbUhomeEquipAttrValRel_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeEquipAttrValRel_Del(const string& strMsg, const int iCmdId);
        // 48-设备与属性关系
        int Do_TbUhomeEquipAttrRel_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TbUhomeEquipAttrRel_Del(const string& strMsg, const int iCmdId);
        // 49-停车卡
        int Do_BillParkingCard_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_BillParkingCard_Del(const string& strMsg, const int iCmdId);
        // 50-卡类型授权表 parking_card_type_auth
        int Do_ParkingCardTypeAuth_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_ParkingCardTypeAuth_Del(const string& strMsg, const int iCmdId);
        // 51-岗亭信息 parking_sentry
        int Do_ParkingSentry_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_ParkingSentry_Del(const string& strMsg, const int iCmdId);
        // 52-设备数据明细采集属性
        int Do_EquipTemplateAttr_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_EquipTemplateAttr_Del(const string& strMsg, const int iCmdId);
        // 53-设备阀值采集明细属性
        int Do_EquipThresholdAttr_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_EquipThresholdAttr_Del(const string& strMsg, const int iCmdId);
		// 54-月卡类型车位关系
		int Do_CardTypeParkingRel_Add_Upd(const string& strMsg, const int iCmdId);
		int Do_CardTypeParkingRel_Del(const string& strMsg, const int iCmdId);
		// 55-楼层表
        int Do_TBUhomeFloor_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_TBUhomeFloor_Del(const string& strMsg, const int iCmdId);
		// 56-租赁空间资源表
        int Do_ResLease_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_ResLease_Del(const string& strMsg, const int iCmdId);
        // 60-账目类型
        int Do_AcctItemType_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_AcctItemType_Del(const string& strMsg, const int iCmdId);
        // 61-费用科目组信息
        int Do_FeeGroupType_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_FeeGroupType_Del(const string& strMsg, const int iCmdId);
        // 62-费用科目
        int Do_FeeItemType_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_FeeItemType_Del(const string& strMsg, const int iCmdId);
        // 63-账目类型与费用科目
        int Do_BillAcctFeeItem_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_BillAcctFeeItem_Del(const string& strMsg, const int iCmdId);
        // 64-省市区字典表
        int Do_Region_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_Region_Del(const string& strMsg, const int iCmdId);
        // 65-黑白名单
        int Do_Person_Black_White_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_Person_Black_White_Del(const string& strMsg, const int iCmdId);
        // 66-土地
        int Do_Blank_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_Blank_Del(const string& strMsg, const int iCmdId);
		// 67-公共区域
        int Do_PubArea_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_PubArea_Del(const string& strMsg, const int iCmdId);
		// 68-场地
        int Do_Field_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_Field_Del(const string& strMsg, const int iCmdId);
		// 69-广告位
        int Do_Billboard_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_Billboard_Del(const string& strMsg, const int iCmdId);
		// MenJin70-员工授权
		int Do_Door_AdminUser_Access_Add_Upd(const string& strMsg, const int iCmdId);
		int Do_Door_AdminUser_Access_Del(const string& strMsg, const int iCmdId);
		// MenJin71-客户门禁授权全量表
		int Do_Door_User_Access_Full_Add_Upd(const string& strMsg, const int iCmdId);
		int Do_Door_User_Access_Full_Del(const string& strMsg, const int iCmdId);
		// -访客与门禁关系
		int Do_Cust_Visit_Log_Add_Upd(const string& strMsg, const int iCmdId);
		int Do_Cust_Visit_Log_Del(const string& strMsg, const int iCmdId);
		// POST73-岗位信息
        int Do_Post_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_Post_Del(const string& strMsg, const int iCmdId);
		// POST74-人员与岗位关系
        int Do_UserPostRel_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_UserPostRel_Del(const string& strMsg, const int iCmdId);

		// 75-设备属性与组织机构关系表
        int Do_EquipmentAttrOrganRel_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_EquipmentAttrOrganRel_Del(const string& strMsg, const int iCmdId);
		// 76-设备类型与组织机构关系
        int Do_EquipmentOrganRel_Add_Upd(const string& strMsg, const int iCmdId);
        int Do_EquipmentOrganRel_Del(const string& strMsg, const int iCmdId);

    private:
		SendMsgToMq *m_sendHandler;
};

#endif
