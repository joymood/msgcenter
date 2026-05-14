/********************************************
 **  模块名称：msgdealer.cpp
 **  模块功能: 消息处理，根据命令集进行消息转换(解析protobuf报文)
 **  模块简述:
 **  编 写 人: lzw978
 **  日    期: 2017.07.25
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 表的insert和update操作，解析aftercolumn； delete操作，解析beforecolumn；
 **  问    题：
 *********************************************/

#include <unistd.h>
#include <string>
#include <vector>
#include <string.h>
#include <stdio.h>

#include "msgdealer.h"
#include "publicfuc.h"
#include "log.h"
#include "readersWriterData.h"
#include "servicedb.h"
#include "SubscribeAuth.h"
#include "handler.h"

extern TReadersWriterData<vecIDList > g_vOrganIdList;
extern TReadersWriterData<vecIDList > g_vCommIdList;

MsgDealer::MsgDealer(SendMsgToMq *sendHandler):m_sendHandler(sendHandler)
{
}

MsgDealer::~MsgDealer()
{
}

// 消息处理 [走配置的数据分域]
int MsgDealer::dealConfigArea(const string &tablename,::com::alibaba::otter::canal::protocol::Entry &entryMsg)
{	
	if(tablename.length() <= 0 || m_sendHandler == nullptr)
	{
		LOG_DEBUG("param invalid tablename=[%s] || m_sendHandler == nullptr", tablename.c_str());
		return SYS_ERR_SUCCESS;
	}
	
	PtrHandler ptr(new Handler);
	ptr->Init(tablename,m_sendHandler);

	return ptr->Deal(entryMsg);
}

int MsgDealer::processMsg(Msg *pReqMsg)
{
    int nCmdID;
    int nRet = SYS_ERR_SUCCESS;

    LOG_DEBUG("DealMsgThread[%lu] cmdID=[%d]", (unsigned int)pthread_self(), pReqMsg->getCmdID());

    // 获取处理指令和报文体
    nCmdID = pReqMsg->getCmdID();

    // 解析MQ报文
    Entry entryMsg;
    entryMsg.ParseFromString(pReqMsg->getMsgBody());

    // 判断报文头、报文数据体是否存在
    if( entryMsg.has_header() && entryMsg.has_storevalue())
    {
        // 根据CmdID进行相应的业务处理(新增与更新同一流程,case贯穿)
        const string& rowDatas = entryMsg.storevalue();
        switch(nCmdID)
        {
            // 10-组织机构
            case ORGAN_ADD:
            case ORGAN_UPD:
                nRet = Do_Organ_Add_Upd(rowDatas, nCmdID);
                break;
            case ORGAN_DEL:
                nRet = Do_Organ_Del(rowDatas, nCmdID);
                break;

            // 11-项目信息
            case COMMUNITY_ADD:
                // 新增项目信息时还未挂靠组织机构,不进行处理
                break;
            case COMMUNITY_UPD:
                nRet = Do_Community_Add_Upd(rowDatas, nCmdID);
                break;
            case COMMUNITY_DEL:
                nRet = Do_Community_Del(rowDatas, nCmdID);
                break;

            // 12-项目位置
            case POSITION_ADD:
            case POSITION_UPD:
                nRet = Do_Position_Add_Upd(rowDatas, nCmdID);
                break;
            case POSTTION_DEL:
                nRet = Do_Position_Del(rowDatas, nCmdID);
                break;

            // 13-项目区域
            case AREA_ADD:
            case AREA_UPD:
                nRet = Do_Area_Add_Upd(rowDatas, nCmdID);
                break;
            case AREA_DEL:
                nRet = Do_Area_Del(rowDatas, nCmdID);
                break;

            // 14-楼栋信息
            case BUILD_ADD:
            case BUILD_UPD:
                nRet = Do_Build_Add_Upd(rowDatas, nCmdID);
                break;
            case BUILD_DEL:
                nRet = Do_Build_Del(rowDatas, nCmdID);
                break;

            // 15-单元信息
            case UNIT_ADD:
            case UNIT_UPD:
                nRet = Do_Unit_Add_Upd(rowDatas, nCmdID);
                break;
            case UNIT_DEL:
                nRet = Do_Unit_Del(rowDatas, nCmdID);
                break;

            // 16-房屋信息
            case HOUSE_ADD:
            case HOUSE_UPD:
                nRet = Do_House_Add_Upd(rowDatas, nCmdID);
                break;
            case HOUSE_DEL:
                nRet = Do_House_Del(rowDatas, nCmdID);
                break;

            // 17-员工信息
            case USER_ADD:
            case USER_UPD:
                nRet = Do_User_Add_Upd(rowDatas, nCmdID);
                break;
            case USER_DEL:
                nRet = Do_User_Del(rowDatas, nCmdID);
                break;

            // 18-客户信息
            case CUSTOMER_ADD:
            case CUSTOMER_UPD:
                nRet = Do_Customer_Add_Upd(rowDatas, nCmdID);
                break;
            case CUSTOMER_DEL:
                nRet = Do_Customer_Del(rowDatas, nCmdID);
                break;

            // 19-客户与房屋关系
            case RELATION_ADD:
            case RELATION_UPD:
                nRet = Do_Relation_Add_Upd(rowDatas, nCmdID);
                break;
            case RELATION_DEL:
                nRet = Do_Relation_Del(rowDatas, nCmdID);
                break;

            // 20-车场信息
            case CARPARK_ADD:
            case CARPARK_UPD:
                nRet = Do_CarParking_Add_Upd(rowDatas, nCmdID);
                break;
            case CARPARK_DEL:
                nRet = Do_CarParking_Del(rowDatas, nCmdID);
                break;

            // 21-设备设施信息
            case EQUIP_ADD:
            case EQUIP_UPD:
                nRet = Do_Equipment_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_DEL:
                nRet = Do_Equipment_Del(rowDatas, nCmdID);
                break;

            // 11-项目和组织机构信息(触发项目信息更新)
            // 12-项目位置(触发新增项目位置信息)
            case ORGCOM_REL_ADD:
            case ORGCOM_REL_UPD:
            case ORGCOMREL_ADD_POSITION:
                nRet = Do_OrgComRel_Add_Upd(rowDatas, nCmdID);
                nRet = Do_OrgComRel_Add_Position(rowDatas);  
                break;
            case ORGCOM_REL_DEL:
                nRet = Do_OrgComRel_Del(rowDatas, nCmdID);
                break;

            // 22-自定义区域信息
            case CUSTAREA_ADD:
            case CUSTAREA_UPD:
                nRet = Do_OrganAreaRel_Add_Upd(rowDatas, nCmdID);
                break;
            case CUSTAREA_DEL:
                nRet = Do_OrganAreaRel_Del(rowDatas, nCmdID);
                break;

            // 23-车位信息
            case CARPLACE_ADD:
            case CARPLACE_UPD:
                nRet = Do_CarPlace_Add_Upd(rowDatas, nCmdID);
                break;
            case CARPLACE_DEL:
                nRet = Do_CarPlace_Del(rowDatas, nCmdID);
                break;

            // 24-客户房屋车位关系信息
            case CUSTCAR_REL_ADD:
            case CUSTCAR_REL_UPD:
                nRet = Do_CustCarRel_Add_Upd(rowDatas, nCmdID);
                break;
            case CUSTCAR_REL_DEL:
                nRet = Do_CustCarRel_Del(rowDatas, nCmdID);
                break;

            // 25-职位信息表
            case JOBTITLE_ADD:
            case JOBTITLE_UPD:
                nRet = Do_JobTitle_Add_Upd(rowDatas, nCmdID);
                break;
            case JOBTITLE_DEL:
                nRet = Do_JobTitle_Del(rowDatas, nCmdID);
                break;

            // 26-用户信息
            // 27-道闸信息
            case PARKING_EQUIP_ADD:
            case PARKING_EQUIP_UPD:
                nRet = Do_ParkingEquipment_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_EQUIP_DEL:
                nRet = Do_ParkingEquipment_Del(rowDatas, nCmdID);
                break;

            // 28-道闸与月卡授权
            case PARKING_EQUIP_AUTH_ADD:
            case PARKING_EQUIP_AUTH_UPD:
                nRet = Do_ParkingEquipAuth_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_EQUIP_AUTH_DEL:
                nRet = Do_ParkingEquipAuth_Del(rowDatas, nCmdID);
                break;

            // 29-业主停车卡关系
            case PARKING_CARD_REL_ADD:
            case PARKING_CARD_REL_UPD:
                nRet = Do_BillOwnerParkingCardRel_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_CARD_REL_DEL:
                nRet = Do_BillOwnerParkingCardRel_Del(rowDatas, nCmdID);
                break;

            // 30-月卡定义信息
            case PARKING_CARD_DEF_ADD:
            case PARKING_CARD_DEF_UPD:
                nRet = Do_BillParkingCardDef_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_CARD_DEF_DEL:
                nRet = Do_BillParkingCardDef_Del(rowDatas, nCmdID);
                break;

            // 31-设备类型信息
            case EQUIP_TYPE_ADD:
            case EQUIP_TYPE_UPD:
                nRet = Do_TbUhomeEquipment_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_TYPE_DEL:
                nRet = Do_TbUhomeEquipment_Del(rowDatas, nCmdID);
                break;

            // 32-设备属性
            case EQUIP_ATTR_ADD:
            case EQUIP_ATTR_UPD:
                nRet = Do_TbUhomeEquipmentAttr_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_ATTR_DEL:
                nRet = Do_TbUhomeEquipmentAttr_Del(rowDatas, nCmdID);
                break;

            // 33-设备属性值
            case EQUIP_ATTR_VAL_ADD:
            case EQUIP_ATTR_VAL_UPD:
                nRet = Do_TbUhomeEquipmentAttrVal_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_ATTR_VAL_DEL:
                nRet = Do_TbUhomeEquipmentAttrVal_Del(rowDatas, nCmdID);
                break;

            // 34-设备实例信息
            case EQUIP_INST_ADD:
            case EQUIP_INST_UPD:
                nRet = Do_TbUhomeEquipmentInst_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_INST_DEL:
                nRet = Do_TbUhomeEquipmentInst_Del(rowDatas, nCmdID);
                break;

            // 35-设备实例属性
            case EQUIP_INST_ATTR_ADD:
            case EQUIP_INST_ATTR_UPD:
                nRet = Do_TbUhomeEquipInstAttr_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_INST_ATTR_DEL:
                nRet = Do_TbUhomeEquipInstAttr_Del(rowDatas, nCmdID);
                break;

            // 36-设备实例关系信息
            case EQUIP_INST_REL_ADD:
            case EQUIP_INST_REL_UPD:
                nRet = Do_EquipmentInstRel_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_INST_REL_DEL:
                nRet = Do_EquipmentInstRel_Del(rowDatas, nCmdID);
                break;

            // 37-门禁
            case DOOR_ADD:
            case DOOR_UPD:
                nRet = Do_TbUhomeDoor_Add_Upd(rowDatas, nCmdID);
                break;
            case DOOR_DEL:
                nRet = Do_TbUhomeDoor_Del(rowDatas, nCmdID);
                break;

            // 38-门禁授权
            case DOOR_AUTH_ADD:
            case DOOR_AUTH_UPD:
                nRet = Do_TbUhomeUserAccess_Add_Upd(rowDatas, nCmdID);
                break;
            case DOOR_AUTH_DEL:
                nRet = Do_TbUhomeUserAccess_Del(rowDatas, nCmdID);
                break;

            // 39-管家与区域关系
            case USERAREA_REL_ADD:
            case USERAREA_REL_UPD:
                nRet = Do_TbUhomeUserAreaRel_Add_Upd(rowDatas, nCmdID);
                break;
            case USERAREA_REL_DEL:
                nRet = Do_TbUhomeUserAreaRel_Del(rowDatas, nCmdID);
                break;

            // 40-车辆信息
            case CAR_INF_ADD:
            case CAR_INF_UPD:
                nRet = Do_TbUhomeCarInfo_Add_Upd(rowDatas, nCmdID);
                break;
            case CAR_INF_DEL:
                nRet = Do_TbUhomeCarInfo_Del(rowDatas, nCmdID);
                break;

            // 41-客户与电梯门禁关系
            // 42-员工与电梯关系
            // 43-员工与门禁关系

            // 44-车场区域
            case PLACE_AREA_ADD:
            case PLACE_AREA_UPD:
                nRet = Do_TbUhomePlaceArea_Add_Upd(rowDatas, nCmdID);
                break;
            case PLACE_AREA_DEL:
                nRet = Do_TbUhomePlaceArea_Del(rowDatas, nCmdID);
                break;

            // 45-车道
            case PARKING_LANE_ADD:
            case PARKING_LANE_UPD:
                nRet = Do_ParkingLane_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_LANE_DEL:
                nRet = Do_ParkingLane_Del(rowDatas, nCmdID);
                break;

            // 46-出入口
            case PARKING_DOOR_ADD:
            case PARKING_DOOR_UPD:
                nRet = Do_ParkingDoor_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_DOOR_DEL:
                nRet = Do_ParkingDoor_Del(rowDatas, nCmdID);
                break;

            // 47-设备属性与属性值关系表
            case EQUIP_ATTR_VAL_REL_ADD:
            case EQUIP_ATTR_VAL_REL_UPD:
                nRet = Do_TbUhomeEquipAttrValRel_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_ATTR_VAL_REL_DEL:
                nRet = Do_TbUhomeEquipAttrValRel_Del(rowDatas, nCmdID);
                break;

            // 48-设备与属性关系表
            case EQUIP_ATTR_REL_ADD:
            case EQUIP_ATTR_REL_UPD:
                nRet = Do_TbUhomeEquipAttrRel_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_ATTR_REL_DEL:
                nRet = Do_TbUhomeEquipAttrRel_Del(rowDatas, nCmdID);
                break;

            // 49-停车卡信息
            case PARKING_CARD_ADD:
            case PARKING_CARD_UPD:
                nRet = Do_BillParkingCard_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_CARD_DEL:
                nRet = Do_BillParkingCard_Del(rowDatas, nCmdID);
                break;

            // 50-卡信息授权
            case PARKING_CARD_TYPE_AUTH_ADD:
            case PARKING_CARD_TYPE_AUTH_UPD:
                nRet = Do_ParkingCardTypeAuth_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_CARD_TYPE_AUTH_DEL:
                nRet = Do_ParkingCardTypeAuth_Del(rowDatas, nCmdID);
                break;

            // 51-岗亭信息
            case PARKING_SENTRY_ADD:
            case PARKING_SENTRY_UPD:
                nRet = Do_ParkingSentry_Add_Upd(rowDatas, nCmdID);
                break;
            case PARKING_SENTRY_DEL:
                nRet = Do_ParkingSentry_Del(rowDatas, nCmdID);
                break;

            // 52-设备数据采集明细属性
            case EQUIP_TEMPLATE_ATTR_ADD:
            case EQUIP_TEMPLATE_ATTR_UPD:
                nRet = Do_EquipTemplateAttr_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_TEMPLATE_ATTR_DEL:
                nRet = Do_EquipTemplateAttr_Del(rowDatas, nCmdID);
                break;

            // 53-设备阀值采集明细属性
            case EQUIP_THRESHOLD_ATTR_ADD:
            case EQUIP_THRESHOLD_ATTR_UPD:
                nRet = Do_EquipThresholdAttr_Add_Upd(rowDatas, nCmdID);
                break;
            case EQUIP_THRESHOLD_ATTR_DEL:
                nRet = Do_EquipThresholdAttr_Del(rowDatas, nCmdID);
                break;
            // 54-月卡类型车位关系
            case CARD_TYPE_PARKING_TYPE_ADD:
            case CARD_TYPE_PARKING_TYPE_UPD:
                nRet = Do_CardTypeParkingRel_Add_Upd(rowDatas, nCmdID);
                break;
            case CARD_TYPE_PARKING_TYPE_DEL:
                nRet = Do_CardTypeParkingRel_Del(rowDatas, nCmdID);
                break;
            // 55-楼层表
            case FLOOR_ADD:
            case FLOOR_UPD:
                nRet = Do_TBUhomeFloor_Add_Upd(rowDatas, nCmdID);
                break;
            case FLOOR_DEL:
                nRet = Do_TBUhomeFloor_Del(rowDatas, nCmdID);
                break;
            // 56-租赁逻辑资源表
            case RES_LEASE_ADD:
            case RES_LEASE_UPD:
                nRet = Do_ResLease_Add_Upd(rowDatas, nCmdID);
                break;
            case RES_LEASE_DEL:
                nRet = Do_ResLease_Del(rowDatas, nCmdID);
                break;
            // 60-账目类型表
            case ACCT_ITEM_TYPE_ADD:
            case ACCT_ITEM_TYPE_UPD:
                nRet = Do_AcctItemType_Add_Upd(rowDatas, nCmdID);
                break;
            case ACCT_ITEM_TYPE_DEL:
                nRet = Do_AcctItemType_Del(rowDatas, nCmdID);
                break;
            // 61-费用科目组表
            case FEE_GROUP_TYPE_ADD:
            case FEE_GROUP_TYPE_UPD:
                nRet = Do_FeeGroupType_Add_Upd(rowDatas, nCmdID);
                break;
            case FEE_GROUP_TYPE_DEL:
                nRet = Do_FeeGroupType_Del(rowDatas, nCmdID);
                break;
            // 62-费用科目表
            case FEE_ITEM_TYPE_ADD:
            case FEE_ITEM_TYPE_UPD:
                nRet = Do_FeeItemType_Add_Upd(rowDatas, nCmdID);
                break;
            case FEE_ITEM_TYPE_DEL:
                nRet = Do_FeeItemType_Del(rowDatas, nCmdID);
                break;
            // 63-账目类型与费用科目关系表
            case BILL_ACCT_FEE_ITEM_ADD:
            case BILL_ACCT_FEE_ITEM_UPD:
                nRet = Do_BillAcctFeeItem_Add_Upd(rowDatas, nCmdID);
                break;
            case BILL_ACCT_FEE_ITEM_DEL:
                nRet = Do_BillAcctFeeItem_Del(rowDatas, nCmdID);
                break;
            // 64-省市区字典表
            case REGION_ADD:
            case REGION_UPD:
                nRet = Do_Region_Add_Upd(rowDatas, nCmdID);
                break;
            case REGION_DEL:
                nRet = Do_Region_Del(rowDatas, nCmdID);
                break;
            // 65-黑白名单
            case PERSON_BLACK_WHITE_ADD:
            case PERSON_BLACK_WHITE_UPD:
                nRet = Do_Person_Black_White_Add_Upd(rowDatas, nCmdID);
                break;
            case PERSON_BLACK_WHITE_DEL:
                nRet = Do_Person_Black_White_Del(rowDatas, nCmdID);
                break;
			// 66-土地
			case BLANK_ADD:
			case BLANK_UPD:
				nRet = Do_Blank_Add_Upd(rowDatas, nCmdID);
				break;
			case BLANK_DEL:
				nRet = Do_Blank_Del(rowDatas, nCmdID);
				break;
			// 67-公共区域
			case PUBAREA_ADD:
			case PUBAREA_UPD:
				nRet = Do_PubArea_Add_Upd(rowDatas, nCmdID);
				break;
			case PUBAREA_DEL:
				nRet = Do_PubArea_Del(rowDatas, nCmdID);
				break;
			// 68-场地
			case FIELD_ADD:
			case FIELD_UPD:
				nRet = Do_Field_Add_Upd(rowDatas, nCmdID);
				break;
			case FIELD_DEL:
				nRet = Do_Field_Del(rowDatas, nCmdID);
				break;
			// 69-广告位
			case BILLBOARD_ADD:
			case BILLBOARD_UPD:
				nRet = Do_Billboard_Add_Upd(rowDatas, nCmdID);
				break;
			case BILLBOARD_DEL:
				nRet = Do_Billboard_Del(rowDatas, nCmdID);
				break;
			case DOOR_ADMINUSER_ACCESS_ADD:	// 员工门禁授权
			case DOOR_ADMINUSER_ACCESS_UPD:
				nRet = Do_Door_AdminUser_Access_Add_Upd(rowDatas, nCmdID);
				break;
			case DOOR_ADMINUSER_ACCESS_DEL:
				nRet = Do_Door_AdminUser_Access_Del(rowDatas, nCmdID);
				break;
			case DOOR_USER_ACCESS_FULL_ADD:	// 客户门禁授权全量
			case DOOR_USER_ACCESS_FULL_UPD:
				nRet = Do_Door_User_Access_Full_Add_Upd(rowDatas, nCmdID);
				break;
			case DOOR_USER_ACCESS_FULL_DEL:
				nRet = Do_Door_User_Access_Full_Del(rowDatas, nCmdID);
				break;
			case CUST_VISIT_LOG_ADD:	// 访客与门禁关系
			case CUST_VISIT_LOG_UPD:
				nRet = Do_Cust_Visit_Log_Add_Upd(rowDatas, nCmdID);
				break;
			case CUST_VISIT_LOG_DEL:
				nRet = Do_Cust_Visit_Log_Del(rowDatas, nCmdID);
				break;
			// POST73-岗位信息
			case POST_ADD:
			case POST_UPD:
				nRet = Do_Post_Add_Upd(rowDatas, nCmdID);
				break;
			case POST_DEL:
				nRet = Do_Post_Del(rowDatas, nCmdID);
				break;
			// POST74-人员与岗位关系
			case USER_POST_REL_ADD:
			case USER_POST_REL_UPD:
				nRet = Do_UserPostRel_Add_Upd(rowDatas, nCmdID);
				break;
			case USER_POST_REL_DEL:
				nRet = Do_UserPostRel_Del(rowDatas, nCmdID);
				break;				
			// 75-设备属性与组织机构关系表
			case EQUIPMENT_ATTR_ORGAN_REL_ADD:
			case EQUIPMENT_ATTR_ORGAN_REL_UPD:
				nRet = Do_EquipmentAttrOrganRel_Add_Upd(rowDatas, nCmdID);
				break;
			case EQUIPMENT_ATTR_ORGAN_REL_DEL:
				nRet = Do_EquipmentAttrOrganRel_Del(rowDatas, nCmdID);
				break;
			// 76-设备类型与组织机构关系
			case EQUIPMENT_ORGAN_REL_ADD:
			case EQUIPMENT_ORGAN_REL_UPD:
				nRet = Do_EquipmentOrganRel_Add_Upd(rowDatas, nCmdID);
				break;
			case EQUIPMENT_ORGAN_REL_DEL:
				nRet = Do_EquipmentOrganRel_Del(rowDatas, nCmdID);
				break;		
			// 刷新订阅权限
            case FLUSH_SUBSCRIBE_AUTH:
            {
                bool bRet = SubscribeAuth::getInstance()->flush();
                if (!bRet)
                {
                    LOG_ERROR("deal FLUSH_SUBSCRIBE_AUTH cmdID failed ");
                    nRet = SYS_MC_FLUSH_AUTH_FAILED;
                }
                else
                {
                    nRet = SYS_ERR_SUCCESS;
                }
                break;
            }
            // 其他
            default:
                LOG_ERROR("Switch unknown cmdID! [%d]", nCmdID);
                break;
        }
    }
    else
    {
        LOG_ERROR("msg format is invalid, content [%s], cmd[%d]", pReqMsg->getMsgBody().c_str(), nCmdID);
        nRet = SYS_MC_DATA_DROPED;
    }
	
    return nRet;
}

// 解析afterColumn数据存放到列表数据结构中(适用于新增和更新)
void MsgDealer::parseAfterColumnData(RowChange &rowChgBody, TableData &tableData, const std::set<std::string> &setListenFeild)
{
	bool bIsUpdate;
    tableData.clear();
    int nRowDatas = rowChgBody.rowdatas_size();
    for (int i = 0; i < nRowDatas; ++i)
    {
		ColumnData oneColumn;
        // 解析明细，获取字段名和字段值
        int nColumn = rowChgBody.rowdatas(i).aftercolumns_size();
		bIsUpdate = false;
        for (int j = 0; j < nColumn; ++j)
		{
			Column afterColumn = rowChgBody.rowdatas(i).aftercolumns(j);
			// 字段名转换为小写
			string strColumnName = publicFuc::toLower(afterColumn.name());
			if(setListenFeild.find(strColumnName) == setListenFeild.end())
			{
				continue;
			}
			
			if(false == bIsUpdate && true == afterColumn.updated())
			{
				bIsUpdate = true;				
			}
			
				
            // 存储到单条数据结构中
            oneColumn[strColumnName] = afterColumn.value();
        }

		if(bIsUpdate)
		{
			// 单条数据结构存储到列表中
			tableData.push_back(oneColumn);
		}

    }
}

// 解析beforeColumn数据存放到列表数据结构中(适用于删除)
void MsgDealer::parseBeforeColumnData(RowChange &rowChgBody, TableData &tableData)
{
    tableData.clear();
    int nRowDatas = rowChgBody.rowdatas_size();
    for (int i = 0; i < nRowDatas; ++i)
    {
        ColumnData oneColumn;
        int nColumn = rowChgBody.rowdatas(i).beforecolumns_size();
        for (int j = 0; j < nColumn; ++j)
        {
            Column beforeColumn = rowChgBody.rowdatas(i).beforecolumns(j);
            string strColumnName = publicFuc::toLower(beforeColumn.name());
            oneColumn[strColumnName] = beforeColumn.value();
        }
        tableData.push_back(oneColumn);
    }
}

// 业务处理
// organ
int MsgDealer::Do_Organ_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_ORGAN;
    string strKeyId = KEY_ORGAN;
    string strChgType;

    // 列表数据容器
    vecOrganList  vOrganList;
	std::set<std::string> syscodeSet;

    // 解析RowChange
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    // 校验数据体事件是否为插入/更新操作
    if( protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 新增时，刷新缓存，避免数据被过滤
    if (protocol::INSERT == rowChgBody.eventtype())
    {
        // 休眠,避免未查询到organ_rel表数据
        usleep(100000);
        if (!SubscribeAuth::getInstance()->flush())
        {
            LOG_ERROR("flush subscribe auth failed");
            return SYS_ERR_FAILED;
        }
    }

	static const set<string> fieldset = {"organ_id","region_code","organ_code","ismultipar","name","py_name","status","create_time",
							"orgtype","is_head_part","reg_province","reg_city","update_time","organ_icon","userdefined_name",
							"organ_type","e_organ_id","e_source"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    // 获取列表数据到结构体中
    for (unsigned int i = 0; i < tableData.size(); ++i)
    {
        // 组织机构表
        stuOrganTab stuOrganInfo;
        stuOrganInfo.organ_id         = atoi(tableData[i]["organ_id"].c_str());
        // 数据过滤
        if (!SubscribeAuth::getInstance()->authByOrganId(stuOrganInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%d], organID list size=[%d] dont't need deal, continue", stuOrganInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuOrganInfo.region_code      = tableData[i]["region_code"].c_str();
        stuOrganInfo.organ_code       = tableData[i]["organ_code"].c_str();
        stuOrganInfo.ismultipar       = atoi(tableData[i]["ismultipar"].c_str());
        stuOrganInfo.name             = tableData[i]["name"].c_str();
        stuOrganInfo.py_name          = tableData[i]["py_name"].c_str();
        stuOrganInfo.status           = atoi(tableData[i]["status"].c_str());
        stuOrganInfo.create_time      = tableData[i]["create_time"].c_str();
        stuOrganInfo.orgtype          = atoi(tableData[i]["orgtype"].c_str());
        stuOrganInfo.is_head_part     = atoi(tableData[i]["is_head_part"].c_str());
        stuOrganInfo.reg_province     = atoi(tableData[i]["reg_province"].c_str());
        stuOrganInfo.reg_city         = atoi(tableData[i]["reg_city"].c_str());
        stuOrganInfo.update_time      = tableData[i]["update_time"].c_str();
        stuOrganInfo.organ_icon       = tableData[i]["organ_icon"].c_str();
        stuOrganInfo.userdefined_name = tableData[i]["userdefined_name"].c_str();
        stuOrganInfo.organ_type       = atoi(tableData[i]["organ_type"].c_str());
        stuOrganInfo.e_organ_id       = tableData[i]["e_organ_id"].c_str();
        stuOrganInfo.e_source         = tableData[i]["e_source"].c_str();

        // 插入到容器中
        vOrganList.push_back(stuOrganInfo);
		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuOrganInfo.organ_id,0,syscodeSet);	
    }

    // 如果为空,直接返回
    if (vOrganList.size() == 0)
    {
        LOG_DEBUG("vOrganList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    // 组装组织机构信息
    MsgOrgan *sendMsg = new MsgOrgan();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vOrganList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    // 插入到内部发送队列中
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");

    return iRet;
}
int MsgDealer::Do_Organ_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_ORGAN;
    string strKeyId = KEY_ORGAN;
    string strChgType;
    // 列表数据容器
    vecOrganList  vOrganList;
	std::set<std::string> syscodeSet;
	
    // 解析RowChange
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    // 校验数据体事件是否为删除操作
    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表字段数据
    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);

    for (unsigned int i = 0; i<tableData.size(); ++i)
    {
        // 组织机构表
        stuOrganTab stuOrganInfo;
        stuOrganInfo.organ_id = atoi(tableData[i]["organ_id"].c_str());
        // 数据过滤
        if (!SubscribeAuth::getInstance()->authByOrganId(stuOrganInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%d] list_size=[%d] dont't need deal, droped data", stuOrganInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }

		stuOrganInfo.update_time      = tableData[i]["update_time"].c_str();
        // 插入到容器中
        vOrganList.push_back(stuOrganInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuOrganInfo.organ_id,0,syscodeSet);	
    }

    // 如果为空,直接返回
    if (vOrganList.size() == 0)
    {
        LOG_DEBUG("vOrganList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    // 新建消息
    MsgOrgan *sendMsg = new MsgOrgan();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vOrganList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    // 插入到发送消息队列中
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_community
int MsgDealer::Do_Community_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_COMMUNITY;
    string strKeyId = KEY_COMMUNITY;
    string strChgType;
    vecTbUhomeCommList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","organ_id","custom_area_id","name","py_sname","address","community_type","status",
							"build_time","take_over_begin_time","first_join_date","total_area","build_area","description",
							"charge_type","region","create_time","update_time","e_community_id","province","city","street", "code"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i = 0; i < tableData.size(); ++i)
    {
        stuTbUhomeCommunityTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%d] list_size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.organ_id             = atoi(tableData[i]["organ_id"].c_str());
        stuTableInfo.custom_area_id       = atoi(tableData[i]["custom_area_id"].c_str());
        stuTableInfo.name                 = tableData[i]["name"].c_str();
        stuTableInfo.py_sname             = tableData[i]["py_sname"].c_str();
        stuTableInfo.address              = tableData[i]["address"].c_str();
        stuTableInfo.community_type       = tableData[i]["community_type"].c_str();
        stuTableInfo.status               = atoi(tableData[i]["status"].c_str());
        stuTableInfo.build_time           = tableData[i]["build_time"].c_str();
        stuTableInfo.take_over_begin_time = tableData[i]["take_over_begin_time"].c_str();
        stuTableInfo.first_join_date      = tableData[i]["first_join_date"].c_str();
        stuTableInfo.total_area           = tableData[i]["total_area"].c_str();
        stuTableInfo.build_area           = tableData[i]["build_area"].c_str();
        stuTableInfo.description          = tableData[i]["description"].c_str();
        stuTableInfo.charge_type          = atoi(tableData[i]["charge_type"].c_str());
        stuTableInfo.region               = atoi(tableData[i]["region"].c_str());
        stuTableInfo.create_time          = tableData[i]["create_time"].c_str();
        stuTableInfo.update_time          = tableData[i]["update_time"].c_str();
        stuTableInfo.thirdCommunityId     = tableData[i]["e_community_id"].c_str();
        stuTableInfo.province             = atoi(tableData[i]["province"].c_str());
        stuTableInfo.city                 = atoi(tableData[i]["city"].c_str());
        stuTableInfo.street               = atoi(tableData[i]["street"].c_str());
		stuTableInfo.code				  = tableData[i]["code"];
        
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgCommunity *sendMsg = new MsgCommunity();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_Community_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_COMMUNITY;
    string strKeyId = KEY_COMMUNITY;
    string strChgType;
    vecTbUhomeCommList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeCommunityTab stuTableInfo;

        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%d] list_size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.organ_id             = atoi(tableData[i]["organ_id"].c_str());
        stuTableInfo.update_time          = tableData[i]["update_time"].c_str();
        stuTableInfo.thirdCommunityId     = tableData[i]["e_community_id"].c_str();

        vTableList.push_back(stuTableInfo);
		
		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgCommunity *sendMsg = new MsgCommunity();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_community_position
int MsgDealer::Do_Position_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_POSITION;
    string strKeyId = KEY_POSITION;
    string strChgType;
    vecTbUhomeCommPosiList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","position_id","position_type","sub_position_type","position_picture_path","description",
							"position_name","create_date","modify_date","state", "object_id", "up_position_id"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeCommunityPositionTab stuTableInfo;

        stuTableInfo.community_id          = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.position_id           = atoi(tableData[i]["position_id"].c_str());
        stuTableInfo.position_type         = atoi(tableData[i]["position_type"].c_str());
        stuTableInfo.sub_position_type     = atoi(tableData[i]["sub_position_type"].c_str());
        stuTableInfo.position_picture_path = tableData[i]["position_picture_path"].c_str();
        stuTableInfo.description           = tableData[i]["description"].c_str();
        stuTableInfo.position_name         = tableData[i]["position_name"].c_str();
        stuTableInfo.create_date           = tableData[i]["create_date"].c_str();
        stuTableInfo.modify_date           = tableData[i]["modify_date"].c_str();
        stuTableInfo.state                 = atoi(tableData[i]["state"].c_str());
        stuTableInfo.objId                 = tableData[i]["object_id"].c_str();
        stuTableInfo.up_position_id        = atoi(tableData[i]["up_position_id"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgPosition *sendMsg = new MsgPosition();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_Position_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_POSITION;
    string strKeyId = KEY_POSITION;
    string strChgType;
    vecTbUhomeCommPosiList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeCommunityPositionTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.position_id  = atoi(tableData[i]["position_id"].c_str());
        stuTableInfo.modify_date  = tableData[i]["modify_date"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgPosition *sendMsg = new MsgPosition();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_area
int MsgDealer::Do_Area_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_AREA;
    string strKeyId = KEY_AREA;
    string strChgType;
    vecTbUhomeAreaList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","area_id","name","status","create_time","update_time","butler_name","butler_tel"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeAreaTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.area_id     = atoi(tableData[i]["area_id"].c_str());
        stuTableInfo.name        = tableData[i]["name"].c_str();
        stuTableInfo.status      = atoi(tableData[i]["status"].c_str());
        stuTableInfo.create_time = tableData[i]["create_time"].c_str();
        stuTableInfo.update_time = tableData[i]["update_time"].c_str();
        stuTableInfo.butler_name = tableData[i]["butler_name"].c_str();
        stuTableInfo.butler_tel = tableData[i]["butler_tel"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgArea *sendMsg = new MsgArea();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");

    return iRet;
}
int MsgDealer::Do_Area_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_AREA;
    string strKeyId = KEY_AREA;
    string strChgType;
    vecTbUhomeAreaList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeAreaTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.area_id     = atoi(tableData[i]["area_id"].c_str());
        stuTableInfo.update_time = tableData[i]["update_time"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgArea *sendMsg = new MsgArea();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_build
int MsgDealer::Do_Build_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_BUILD;
    string strKeyId = KEY_BUILD;
    string strChgType;
    vecTbUhomeBuildList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","build_id","area_id","status","name","build_floor","create_time","update_time",
							"code","e_build_id", "build_house_type"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeBuildTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.build_id     = atoi(tableData[i]["build_id"].c_str());
        stuTableInfo.area_id      = atoi(tableData[i]["area_id"].c_str());
        stuTableInfo.status       = atoi(tableData[i]["status"].c_str());
        stuTableInfo.name         = tableData[i]["name"].c_str();
        stuTableInfo.build_floor  = atoi(tableData[i]["build_floor"].c_str());
        stuTableInfo.create_time  = tableData[i]["create_time"].c_str();
        stuTableInfo.update_time  = tableData[i]["update_time"].c_str();
        stuTableInfo.code         = tableData[i]["code"].c_str();
        stuTableInfo.thirdBuildId = tableData[i]["e_build_id"].c_str();
		stuTableInfo.build_house_type = tableData[i]["build_house_type"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgBuild *sendMsg = new MsgBuild();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_Build_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_BUILD;
    string strKeyId = KEY_BUILD;
    string strChgType;
    vecTbUhomeBuildList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeBuildTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.build_id     = atoi(tableData[i]["build_id"].c_str());
        stuTableInfo.update_time  = tableData[i]["update_time"].c_str();
        stuTableInfo.thirdBuildId = tableData[i]["e_build_id"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgBuild *sendMsg = new MsgBuild();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_build_unit
int MsgDealer::Do_Unit_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_UNIT;
    string strKeyId = KEY_UNIT;
    string strChgType;
    vecTbUhomeBuildUnitList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"build_sid","sid","unit_name","status","syn_time","code","e_unit_id"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeBuildUnitTab stuTableInfo;
        stuTableInfo.build_sid      = atoi(tableData[i]["build_sid"].c_str());
        stuTableInfo.sid            = atoi(tableData[i]["sid"].c_str());
        stuTableInfo.unit_name      = tableData[i]["unit_name"].c_str();
        stuTableInfo.status         = atoi(tableData[i]["status"].c_str());
        stuTableInfo.syn_time       = tableData[i]["syn_time"].c_str();
        stuTableInfo.code           = tableData[i]["code"].c_str();
        stuTableInfo.thirdUnitId    = tableData[i]["e_unit_id"].c_str();

        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgUnit *sendMsg = new MsgUnit();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	// 没有organ_id、community_id鉴权的，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_Unit_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_UNIT;
    string strKeyId = KEY_UNIT;
    string strChgType;
    vecTbUhomeBuildUnitList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeBuildUnitTab stuTableInfo;
        stuTableInfo.build_sid      = atoi(tableData[i]["build_sid"].c_str());
        stuTableInfo.sid            = atoi(tableData[i]["sid"].c_str());
        stuTableInfo.thirdUnitId    = tableData[i]["e_unit_id"].c_str();
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgUnit *sendMsg = new MsgUnit();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	// 没有organ_id、community_id鉴权的，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_house
int MsgDealer::Do_House_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_HOUSE;
    string strKeyId = KEY_HOUSE;
    string strChgType;
    vecTbUhomeHouseList vTableList;
	std::set<std::string> syscodeSet;
    
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","house_id","build_id","unit_id","room_no","floor","bill_area","area","house_type",
						"house_category","main_house_id","sub_house_id","house_status","status_type","create_time","update_time",
						"status","code","use_area","house_name","e_house_id","resources_type","inner_area","share_area","basement",
						"sales_area","garden","floor_id", "virtual_flag", "res_type"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}
    
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeHouseTab stuTableInfo;
        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.house_id       = atoi(tableData[i]["house_id"].c_str());
        stuTableInfo.build_id       = atoi(tableData[i]["build_id"].c_str());
        stuTableInfo.unit_id        = atoi(tableData[i]["unit_id"].c_str());
        stuTableInfo.room_no        = tableData[i]["room_no"].c_str();
        stuTableInfo.floor          = atoi(tableData[i]["floor"].c_str());
        stuTableInfo.bill_area      = atof(tableData[i]["bill_area"].c_str());
        stuTableInfo.area           = atof(tableData[i]["area"].c_str());
        stuTableInfo.house_type     = atoi(tableData[i]["house_type"].c_str());
        stuTableInfo.house_category = tableData[i]["house_category"].c_str();
        stuTableInfo.main_house_id  = atoi(tableData[i]["main_house_id"].c_str());
        stuTableInfo.sub_house_id   = atoi(tableData[i]["sub_house_id"].c_str());
        stuTableInfo.house_status   = atoi(tableData[i]["house_status"].c_str());
        stuTableInfo.status_type    = tableData[i]["status_type"].c_str();
        stuTableInfo.create_time    = tableData[i]["create_time"].c_str();
        stuTableInfo.update_time    = tableData[i]["update_time"].c_str();
        stuTableInfo.status         = atoi(tableData[i]["status"].c_str());
        stuTableInfo.code           = tableData[i]["code"].c_str();
        stuTableInfo.use_area       = atof(tableData[i]["use_area"].c_str());
		stuTableInfo.house_name     = tableData[i]["house_name"].c_str();
        stuTableInfo.thirdHouseId   = tableData[i]["e_house_id"].c_str();
        stuTableInfo.resType        = atoi(tableData[i]["resources_type"].c_str());
        stuTableInfo.innerArea      = atof(tableData[i]["inner_area"].c_str());
        stuTableInfo.shareArea      = atof(tableData[i]["share_area"].c_str());
        stuTableInfo.basementArea   = atof(tableData[i]["basement"].c_str());
        stuTableInfo.salesArea      = atof(tableData[i]["sales_area"].c_str());
        stuTableInfo.gardenArea     = atof(tableData[i]["garden"].c_str());
        stuTableInfo.floor_id       = atoi(tableData[i]["floor_id"].c_str());
		stuTableInfo.virtual_flag       = atoi(tableData[i]["virtual_flag"].c_str());
		stuTableInfo.purposeType       = atoi(tableData[i]["res_type"].c_str());

        
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }
    
    if (vTableList.size() == 0)
    {
        LOG_DEBUG("is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgHouse *sendMsg = new MsgHouse();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_House_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_HOUSE;
    string strKeyId = KEY_HOUSE;
    string strChgType;
    vecTbUhomeHouseList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeHouseTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.house_id    = atoi(tableData[i]["house_id"].c_str());
        stuTableInfo.update_time = tableData[i]["update_time"].c_str();
        stuTableInfo.thirdHouseId   = tableData[i]["e_house_id"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgHouse *sendMsg = new MsgHouse();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_admin_user
int MsgDealer::Do_User_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_USER;
    string strKeyId = KEY_USER;
    string strChgType;
    vecTbUhomeAdminUserList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"organ_id","user_id","name","ico","tel","jobid","job_number","email","sex","status","address","identity",
						"create_time","update_time","is_butler","staff_type","curr_address_code","curr_address","e_user_id","user_level",
						"position_type","persg", "user_face","user_title","key_position","edu_id","acct_code","acct_belong"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stTbUhomeAdminUserTab stuTableInfo;
        stuTableInfo.organ_id = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.user_id       = atoi(tableData[i]["user_id"].c_str());
        stuTableInfo.name          = tableData[i]["name"].c_str();
        stuTableInfo.ico           = tableData[i]["ico"].c_str();
        stuTableInfo.tel           = tableData[i]["tel"].c_str();
        stuTableInfo.jobid         = atoi(tableData[i]["jobid"].c_str());
        stuTableInfo.job_number    = tableData[i]["job_number"].c_str();
        stuTableInfo.email         = tableData[i]["email"].c_str();
        stuTableInfo.sex           = atoi(tableData[i]["sex"].c_str());
        stuTableInfo.status        = atoi(tableData[i]["status"].c_str());
        stuTableInfo.address       = tableData[i]["address"].c_str();
        stuTableInfo.identity      = tableData[i]["identity"].c_str();
        stuTableInfo.create_time   = tableData[i]["create_time"].c_str();
        stuTableInfo.update_time   = tableData[i]["update_time"].c_str();
        stuTableInfo.is_butler     = atoi(tableData[i]["is_butler"].c_str());
		stuTableInfo.staff_type    = atoi(tableData[i]["staff_type"].c_str());
        stuTableInfo.locationCode  = tableData[i]["curr_address_code"].c_str();        
        stuTableInfo.locationAddr  = tableData[i]["curr_address"].c_str();
        stuTableInfo.e_user_id     = tableData[i]["e_user_id"].c_str();
		stuTableInfo.user_level    = tableData[i]["user_level"].c_str();
		stuTableInfo.position_type = tableData[i]["position_type"].c_str();
		stuTableInfo.persg    	   = tableData[i]["persg"].c_str();
		stuTableInfo.userFace      = tableData[i]["user_face"].c_str();
		stuTableInfo.user_title    = tableData[i]["user_title"].c_str();
		stuTableInfo.key_position  = tableData[i]["key_position"].c_str();
		stuTableInfo.edu_id		   = atoi(tableData[i]["edu_id"].c_str());
		stuTableInfo.acct_code  = tableData[i]["acct_code"];
		stuTableInfo.acct_belong  = tableData[i]["acct_belong"];
			
        publicFuc::Trim(stuTableInfo.ico);

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgUser *sendMsg = new MsgUser();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_User_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_USER;
    string strKeyId = KEY_USER;
    string strChgType;
    vecTbUhomeAdminUserList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stTbUhomeAdminUserTab stuTableInfo;
        stuTableInfo.organ_id = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.user_id     = atoi(tableData[i]["user_id"].c_str());
        stuTableInfo.update_time = tableData[i]["update_time"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgUser *sendMsg = new MsgUser();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// customer
int MsgDealer::Do_Customer_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CUST;
    string strKeyId = KEY_CUSTOMER;
    string strChgType;
    vecCustomerList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","cust_id","organ_id","person_id","user_id","cust_name","cust_phone","contact_phone","cust_level",
							"address","email","cust_desc","crt_time","mod_time","cust_code","photo_path","cust_source","cust_state",
							"e_user_id","c_id","sex","certi_nbr","cust_pub_type","birthday","cust_work_phone","certi_type","face_path", "strategy_type", "ecology_type", "province", "city", "region", "business_state", "company_type", "taxpayer_id", "job", "qualification"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuCustomerTab stuTableInfo;
        stuTableInfo.community_id    = atoi(tableData[i]["community_id"].c_str());
        stuTableInfo.cust_id         = atoi(tableData[i]["cust_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] cust_id=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size(), stuTableInfo.cust_id);
            continue;
        }
        
        stuTableInfo.organ_id        = atoi(tableData[i]["organ_id"].c_str());
        stuTableInfo.person_id       = atoi(tableData[i]["person_id"].c_str());
        stuTableInfo.user_id         = atoi(tableData[i]["user_id"].c_str());
        stuTableInfo.cust_name       = tableData[i]["cust_name"].c_str();
        stuTableInfo.cust_phone      = tableData[i]["cust_phone"].c_str();
        stuTableInfo.contact_phone   = tableData[i]["contact_phone"].c_str();
        stuTableInfo.cust_level      = atoi(tableData[i]["cust_level"].c_str());
        stuTableInfo.address         = tableData[i]["address"].c_str();
        stuTableInfo.email           = tableData[i]["email"].c_str();
        stuTableInfo.cust_desc       = tableData[i]["cust_desc"].c_str();
        stuTableInfo.crt_time        = tableData[i]["crt_time"].c_str();
        stuTableInfo.mod_time        = tableData[i]["mod_time"].c_str();
        stuTableInfo.cust_code       = tableData[i]["cust_code"].c_str();
		stuTableInfo.photo_path      = tableData[i]["photo_path"].c_str();
        stuTableInfo.cust_source     = tableData[i]["cust_source"].c_str();
        stuTableInfo.cust_state      = atoi(tableData[i]["cust_state"].c_str());
        stuTableInfo.thirdCustId     = tableData[i]["e_user_id"].c_str();
        stuTableInfo.c_id            = atoi(tableData[i]["c_id"].c_str());
        stuTableInfo.sex             = atoi(tableData[i]["sex"].c_str());
        stuTableInfo.certi_nbr       = tableData[i]["certi_nbr"].c_str();
        stuTableInfo.cust_pub_type   = tableData[i]["cust_pub_type"].c_str();
        stuTableInfo.birthday        = tableData[i]["birthday"].c_str();
        stuTableInfo.cust_work_phone = tableData[i]["cust_work_phone"].c_str();
        stuTableInfo.certi_type      = atoi(tableData[i]["certi_type"].c_str());
        stuTableInfo.face_path 		 = tableData[i]["face_path"].c_str();
		stuTableInfo.strategy_type      = atoi(tableData[i]["strategy_type"].c_str());
		stuTableInfo.ecology_type      = atoi(tableData[i]["ecology_type"].c_str());
		stuTableInfo.province      = atoi(tableData[i]["province"].c_str());
		stuTableInfo.city      = atoi(tableData[i]["city"].c_str());
		stuTableInfo.region      = atoi(tableData[i]["region"].c_str());
		stuTableInfo.business_state      = atoi(tableData[i]["business_state"].c_str());
		stuTableInfo.company_type 		 = tableData[i]["company_type"].c_str();
		stuTableInfo.qualification      = atoi(tableData[i]["qualification"].c_str());
		stuTableInfo.job 		 = tableData[i]["job"].c_str();
		stuTableInfo.taxpayer_id 		 = tableData[i]["taxpayer_id"].c_str();
		
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgCustomer *sendMsg = new MsgCustomer();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_Customer_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CUST;
    string strKeyId = KEY_CUSTOMER;
    string strChgType;
    vecCustomerList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuCustomerTab stuTableInfo;
        stuTableInfo.community_id    = atoi(tableData[i]["community_id"].c_str());
        stuTableInfo.cust_id         = atoi(tableData[i]["cust_id"].c_str());
        stuTableInfo.thirdCustId     = tableData[i]["e_user_id"].c_str();
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] cust_id=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size(), stuTableInfo.cust_id);
            continue;
        }
        
        stuTableInfo.mod_time        = tableData[i]["mod_time"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgCustomer *sendMsg = new MsgCustomer();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// cust_house_rel
int MsgDealer::Do_Relation_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_REL;
    string strKeyId = KEY_RELATION;
    string strChgType;
    vecCustHouseList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","cust_house_rel_id","obj_id","cust_id","main_flag","up_cust_id","cust_type","join_time","in_time",
							"out_time","cust_status","crt_time","mod_time","organ_id","cust_rel_type","rel_type","resource_name", "build_id", "unit_id", "eff_time", "exp_time"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuCustHouseRelTab stuTableInfo;
        stuTableInfo.community_id      = atoi(tableData[i]["community_id"].c_str());
        stuTableInfo.cust_house_rel_id = atoi(tableData[i]["cust_house_rel_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] rel_id=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size(), stuTableInfo.cust_house_rel_id);
            continue;
        }
        
        stuTableInfo.obj_id            = atoi(tableData[i]["obj_id"].c_str());
        stuTableInfo.cust_id           = atoi(tableData[i]["cust_id"].c_str());
        stuTableInfo.main_flag         = tableData[i]["main_flag"].c_str();
        stuTableInfo.up_cust_id        = atoi(tableData[i]["up_cust_id"].c_str());
        stuTableInfo.cust_type         = atoi(tableData[i]["cust_type"].c_str());
        stuTableInfo.join_time         = tableData[i]["join_time"].c_str();
        stuTableInfo.in_time           = tableData[i]["in_time"].c_str();
        stuTableInfo.out_time          = tableData[i]["out_time"].c_str();
        stuTableInfo.cust_status       = atoi(tableData[i]["cust_status"].c_str());
        stuTableInfo.crt_time          = tableData[i]["crt_time"].c_str();
        stuTableInfo.mod_time          = tableData[i]["mod_time"].c_str();
        stuTableInfo.organ_id          = atoi(tableData[i]["organ_id"].c_str());
        stuTableInfo.cust_rel_type     = atoi(tableData[i]["cust_rel_type"].c_str());
        stuTableInfo.rel_type          = atoi(tableData[i]["rel_type"].c_str());
		stuTableInfo.resource_name     = tableData[i]["resource_name"].c_str();
		stuTableInfo.build_id          = atoi(tableData[i]["build_id"].c_str());
		stuTableInfo.unit_id          = atoi(tableData[i]["unit_id"].c_str());
		stuTableInfo.eff_time     = tableData[i]["eff_time"].c_str();
		stuTableInfo.exp_time     = tableData[i]["exp_time"].c_str();
					
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgRelation *sendMsg = new MsgRelation();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_Relation_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_REL;
    string strKeyId = KEY_RELATION;
    string strChgType;
    vecCustHouseList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuCustHouseRelTab stuTableInfo;
        stuTableInfo.community_id      = atoi(tableData[i]["community_id"].c_str());
		stuTableInfo.cust_house_rel_id = atoi(tableData[i]["cust_house_rel_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id[%d] list_size[%d] rel_id=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size(), stuTableInfo.cust_house_rel_id);
            continue;
        }
        stuTableInfo.cust_house_rel_id = atoi(tableData[i]["cust_house_rel_id"].c_str());
        stuTableInfo.mod_time          = tableData[i]["mod_time"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgRelation *sendMsg = new MsgRelation();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_parking_place
int MsgDealer::Do_CarParking_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CAR;
    string strKeyId = KEY_CARPARK;
    string strChgType;
    vecParkingPlaceInfList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","place_id","place_code","type_id","description","place_name","place_nums","place_area","place_addr",
							"place_longitude","place_latitude","permit_cards","acct_item_type_id","fee_item_type_id","expire_gate_value",
							"remind_user_id1","remind_user_id2","channel","parking_private_key","is_entity_card","thread_car_parking_id","status",
							"parking_system_id","parking_flag","out_parking_flag","community_parking_seq","charge_method","qr_code_status",
							"sticks_user_list","on_line_status","one_key_lock_status","charging_standard","manager_id","manager_name","manager_tel",
							"create_time","update_time"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingPlaceInfoTab stuTableInfo;
        stuTableInfo.community_id          = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%d] list_size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.place_id              = atoi(tableData[i]["place_id"].c_str());
        stuTableInfo.place_code            = tableData[i]["place_code"].c_str();
        stuTableInfo.type_id               = atoi(tableData[i]["type_id"].c_str());
        stuTableInfo.description           = tableData[i]["description"].c_str();
        stuTableInfo.place_name            = tableData[i]["place_name"].c_str();
        stuTableInfo.place_nums            = atoi(tableData[i]["place_nums"].c_str());
        stuTableInfo.place_area            = atof(tableData[i]["place_area"].c_str());
        stuTableInfo.place_addr            = tableData[i]["place_addr"].c_str();
        stuTableInfo.place_longitude       = atof(tableData[i]["place_longitude"].c_str());
        stuTableInfo.place_latitude        = atof(tableData[i]["place_latitude"].c_str());
        stuTableInfo.permit_cards          = atoi(tableData[i]["permit_cards"].c_str());
        stuTableInfo.acct_item_type_id     = atoi(tableData[i]["acct_item_type_id"].c_str());
        stuTableInfo.fee_item_type_id      = atoi(tableData[i]["fee_item_type_id"].c_str());
        stuTableInfo.expire_gate_value     = atoi(tableData[i]["expire_gate_value"].c_str());
        stuTableInfo.remind_user_id1       = atoi(tableData[i]["remind_user_id1"].c_str());
        stuTableInfo.remind_user_id2       = atoi(tableData[i]["remind_user_id2"].c_str());
        stuTableInfo.channel               = atoi(tableData[i]["channel"].c_str());
        stuTableInfo.parking_private_key   = tableData[i]["parking_private_key"].c_str();
        stuTableInfo.is_entity_card        = atoi(tableData[i]["is_entity_card"].c_str());
        stuTableInfo.thread_car_parking_id = tableData[i]["thread_car_parking_id"].c_str();
        stuTableInfo.status                = atoi(tableData[i]["status"].c_str());
        stuTableInfo.parking_system_id     = atoi(tableData[i]["parking_system_id"].c_str());
        stuTableInfo.parking_flag          = atoi(tableData[i]["parking_flag"].c_str());
        stuTableInfo.out_parking_flag      = atoi(tableData[i]["out_parking_flag"].c_str());
        stuTableInfo.community_parking_seq = atoi(tableData[i]["community_parking_seq"].c_str());
        stuTableInfo.charge_method         = atoi(tableData[i]["charge_method"].c_str());
        stuTableInfo.qr_code_status        = atoi(tableData[i]["qr_code_status"].c_str());
        stuTableInfo.sticks_user_list      = tableData[i]["sticks_user_list"].c_str();
        stuTableInfo.on_line_status        = atoi(tableData[i]["on_line_status"].c_str());
        stuTableInfo.one_key_lock_status   = atoi(tableData[i]["one_key_lock_status"].c_str());
        stuTableInfo.charging_standard     = tableData[i]["charging_standard"].c_str();
        stuTableInfo.manager_id            = atoi(tableData[i]["manager_id"].c_str());
        stuTableInfo.manager_name          = tableData[i]["manager_name"].c_str();
        stuTableInfo.manager_tel           = tableData[i]["manager_tel"].c_str();
        stuTableInfo.create_time           = tableData[i]["create_time"].c_str();
        stuTableInfo.update_time           = tableData[i]["update_time"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgCarParking *sendMsg = new MsgCarParking();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_CarParking_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CAR;
    string strKeyId = KEY_CARPARK;
    string strChgType;
    vecParkingPlaceInfList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingPlaceInfo stuTableInfo;
        stuTableInfo.community_id          = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%d] list_size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.place_id             = atoi(tableData[i]["place_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgCarParking *sendMsg = new MsgCarParking();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_equipment_info
int MsgDealer::Do_Equipment_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP;
    string strKeyId = KEY_EQUIPMENT;
    string strChgType;
    vecEquipMentInfoList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","equipment_id","equipment_code","equipment_name","equipment_type_id","equipment_type_desc",
						"equipment_brand","equipment_model","equipment_posttion","importance","product_date","status","use_date",
						"use_fulLife","supplier","serial_number","warranty_period","equi_status"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipMentInfoTab stuTableInfo;
        stuTableInfo.community_id        = atoi(tableData[i]["community_id"].c_str());
         if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%d] list_size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_id        = atoi(tableData[i]["equipment_id"].c_str());
        stuTableInfo.equipment_code      = tableData[i]["equipment_code"].c_str();
        stuTableInfo.equipment_name      = tableData[i]["equipment_name"].c_str();
        stuTableInfo.equipment_type_id   = tableData[i]["equipment_type_id"].c_str();
        stuTableInfo.equipment_type_desc = tableData[i]["equipment_type_desc"].c_str();
        stuTableInfo.equipment_brand     = tableData[i]["equipment_brand"].c_str();
        stuTableInfo.equipment_model     = tableData[i]["equipment_model"].c_str();
        stuTableInfo.equipment_posttion  = tableData[i]["equipment_posttion"].c_str();
        stuTableInfo.importance          = atoi(tableData[i]["importance"].c_str());
        stuTableInfo.product_date        = tableData[i]["product_date"].c_str();
        stuTableInfo.status              = atoi(tableData[i]["status"].c_str());
        stuTableInfo.use_date            = tableData[i]["use_date"].c_str();
        stuTableInfo.use_fulLife         = atoi(tableData[i]["use_fulLife"].c_str());
        stuTableInfo.supplier            = tableData[i]["supplier"].c_str();
        stuTableInfo.serial_number       = tableData[i]["serial_number"].c_str();
        stuTableInfo.warranty_period     = tableData[i]["warranty_period"].c_str();
        stuTableInfo.equi_status         = atoi(tableData[i]["equi_status"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgEquipment *sendMsg = new MsgEquipment();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_Equipment_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP;
    string strKeyId = KEY_EQUIPMENT;
    string strChgType;
    vecEquipMentInfoList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipMentInfoTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
         if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%d] list_size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_id = atoi(tableData[i]["equipment_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgEquipment *sendMsg = new MsgEquipment();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// organ_com_rel
int MsgDealer::Do_OrgComRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_COMMUNITY;
    string strKeyId = KEY_COMMUNITY;
    string strChgType;
    vecOrganComRelList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 新增时，刷新缓存community_id集合
    if (protocol::INSERT  == rowChgBody.eventtype())
    {
        if (!SubscribeAuth::getInstance()->flush())
        {
            LOG_ERROR("flush subscribe auth failed");
            return SYS_ERR_FAILED;
        }
    }

	static const set<string> fieldset = {"organ_id","rel_id","virtua_organ_id","community_id","link_type","eff_date","exp_date","status","create_date",
							"create_user_id"};	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuOrganComRelTab stuTableInfo;
        stuTableInfo.organ_id        = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.rel_id          = atoi(tableData[i]["rel_id"].c_str());
        stuTableInfo.virtua_organ_id = atoi(tableData[i]["virtua_organ_id"].c_str());
        stuTableInfo.community_id    = atoi(tableData[i]["community_id"].c_str());
        stuTableInfo.link_type       = atoi(tableData[i]["link_type"].c_str());
        stuTableInfo.eff_date        = tableData[i]["eff_date"].c_str();
        stuTableInfo.exp_date        = tableData[i]["exp_date"].c_str();
        stuTableInfo.status          = atoi(tableData[i]["status"].c_str());
        stuTableInfo.create_date     = tableData[i]["create_date"].c_str();
        stuTableInfo.create_user_id  = atoi(tableData[i]["create_user_id"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgOrgComRel *sendMsg = new MsgOrgComRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_OrgComRel_Add_Position(const string& strMsg)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_POSITION;
    string strKeyId = KEY_POSITION;
    string strChgType;
    vecTbUhomeCommPosiList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }
    
	static const set<string> fieldset = {"community_id"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeCommunityPositionTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());

        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))//判断项目id
        {
            LOG_DEBUG("community_id[%ld] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        
        vTableList.push_back(stuTableInfo);  

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }
    
    MsgPosition *sendMsg = new MsgPosition();
    sendMsg->setCmdID(ORGCOMREL_ADD_POSITION);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_OrgComRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_COMMUNITY;
    string strKeyId = KEY_COMMUNITY;
    string strChgType;
    vecOrganComRelList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuOrganComRelTab stuTableInfo;
        stuTableInfo.organ_id        = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.rel_id          = atoi(tableData[i]["rel_id"].c_str());
        stuTableInfo.virtua_organ_id = atoi(tableData[i]["virtua_organ_id"].c_str());
        stuTableInfo.community_id    = atoi(tableData[i]["community_id"].c_str());
        stuTableInfo.status          = atoi(tableData[i]["status"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgOrgComRel *sendMsg = new MsgOrgComRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// organ_area_rel
int MsgDealer::Do_OrganAreaRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CUSTAREA;
    string strKeyId = KEY_CUSTAREA;
    string strChgType;
    vecOrganAreaRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"organ_id","custom_area_id","name","status"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuOrganAreaRelTab stuTableInfo;
        stuTableInfo.organ_id       = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.custom_area_id = atoi(tableData[i]["custom_area_id"].c_str());
        stuTableInfo.name           = tableData[i]["name"].c_str();
        stuTableInfo.status         = atoi(tableData[i]["status"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
		
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgCustAreaRel *sendMsg = new MsgCustAreaRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_OrganAreaRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CUSTAREA;
    string strKeyId = KEY_CUSTAREA;
    string strChgType;
    vecOrganAreaRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuOrganAreaRelTab stuTableInfo;
        stuTableInfo.organ_id       = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.custom_area_id = atoi(tableData[i]["custom_area_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgCustAreaRel *sendMsg = new MsgCustAreaRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// tb_uhome_parking
int MsgDealer::Do_CarPlace_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CARPLACE;
    string strKeyId = KEY_CARPLACE;
    string strChgType;
    vecParkingTabList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","parking_id","parking_area_id","place_id","name","code","create_time","eff_date","exp_date",
							"obj_type","obj_status","update_time","status","description","parking_type","use_area","share_area",
							"property_area","thread_parking_id"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingTab stuTableInfo;
        stuTableInfo.community_id      = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%d] list_size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.parking_id        = atoi(tableData[i]["parking_id"].c_str());
        stuTableInfo.parking_area_id   = atoi(tableData[i]["parking_area_id"].c_str());
        stuTableInfo.place_id          = atoi(tableData[i]["place_id"].c_str());
        stuTableInfo.name              = tableData[i]["name"].c_str();
        stuTableInfo.code              = tableData[i]["code"].c_str();
        stuTableInfo.create_time       = tableData[i]["create_time"].c_str();
        stuTableInfo.eff_date          = tableData[i]["eff_date"].c_str();
        stuTableInfo.exp_date          = tableData[i]["exp_date"].c_str();
        stuTableInfo.obj_type          = atoi(tableData[i]["obj_type"].c_str());
        stuTableInfo.obj_status        = atoi(tableData[i]["obj_status"].c_str());
        stuTableInfo.update_time       = tableData[i]["update_time"].c_str();
        stuTableInfo.status            = atoi(tableData[i]["status"].c_str());
        stuTableInfo.description       = tableData[i]["description"].c_str();
        stuTableInfo.parking_type      = atoi(tableData[i]["parking_type"].c_str());
        stuTableInfo.use_area          = atof(tableData[i]["use_area"].c_str());
        stuTableInfo.share_area        = atof(tableData[i]["share_area"].c_str());
        stuTableInfo.property_area     = atof(tableData[i]["property_area"].c_str());
        stuTableInfo.thread_parking_id = tableData[i]["thread_parking_id"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgCarPlace *sendMsg = new MsgCarPlace();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_CarPlace_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CARPLACE;
    string strKeyId = KEY_CARPLACE;
    string strChgType;
    vecParkingTabList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingTab stuTableInfo;
        stuTableInfo.community_id = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%d] list_size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.parking_id = atoi(tableData[i]["parking_id"].c_str());
        stuTableInfo.thread_parking_id = tableData[i]["thread_parking_id"].c_str();
		stuTableInfo.update_time       = tableData[i]["update_time"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgCarPlace *sendMsg = new MsgCarPlace();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// cust_house_parking_rel
int MsgDealer::Do_CustCarRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CUSTCAR_REL;
    string strKeyId = KEY_CUSTCAR_REL;
    string strChgType;
    vecCustCarRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"cust_house_parking_rel_id","cust_house_rel_id","parking_id","eff_date","exp_date","user_id","status"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuCustHouseParkRelTab stuTableInfo;

        stuTableInfo.cust_house_parking_rel_id = atoi(tableData[i]["cust_house_parking_rel_id"].c_str());
        stuTableInfo.cust_house_rel_id         = atoi(tableData[i]["cust_house_rel_id"].c_str());
        stuTableInfo.parking_id                = atoi(tableData[i]["parking_id"].c_str());
        stuTableInfo.eff_date                  = tableData[i]["eff_date"].c_str();
        stuTableInfo.exp_date                  = tableData[i]["exp_date"].c_str();
        stuTableInfo.user_id                   = atoi(tableData[i]["user_id"].c_str());
        stuTableInfo.status                    = tableData[i]["status"].c_str();

        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgCustCarRel *sendMsg = new MsgCustCarRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_CustCarRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CUSTCAR_REL;
    string strKeyId = KEY_CUSTCAR_REL;
    string strChgType;
    vecCustCarRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuCustHouseParkRelTab stuTableInfo;
        stuTableInfo.cust_house_parking_rel_id = atoi(tableData[i]["cust_house_parking_rel_id"].c_str());
        stuTableInfo.cust_house_rel_id         = atoi(tableData[i]["cust_house_rel_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgCustCarRel *sendMsg = new MsgCustCarRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// jobtitle
int MsgDealer::Do_JobTitle_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_JOBTITLE;
    string strKeyId = KEY_JOBTITLE;
    string strChgType;
    vecJobTitleList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"organ_id","id","job_name","job_code","status"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuJobTitleTab stuTableInfo;
        stuTableInfo.organ_id = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%d] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.jobid    = atoi(tableData[i]["id"].c_str());
        stuTableInfo.jobname  = tableData[i]["job_name"].c_str();
        stuTableInfo.jobcode  = tableData[i]["job_code"].c_str();
        stuTableInfo.status   = atoi(tableData[i]["status"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgJobTitle *sendMsg = new MsgJobTitle();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_JobTitle_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_JOBTITLE;
    string strKeyId = KEY_JOBTITLE;
    string strChgType;
    vecJobTitleList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuJobTitleTab stuTableInfo;
        stuTableInfo.organ_id = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%d] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.jobid = atoi(tableData[i]["id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgJobTitle *sendMsg = new MsgJobTitle();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 用户信息

// 道闸信息: parking_equipment
int MsgDealer::Do_ParkingEquipment_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_EQUIP;
    string strKeyId = KEY_PARKING_EQUIP;
    string strChgType;
    vecParkingEquipmentList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","parking_equip_id","place_id","parking_area_id","door_id","lane_id","equipment_no","equipment_name",
							"equipment_type","equipment_type_name","equipment_model","manufacturer","equipment_status","third_parking_equip_id",
							"operator_id","channel","status","description","create_time","create_user","update_time","update_user"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingEquipmentTab stuTableInfo;

        stuTableInfo.community_id     = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.parking_equip_id       = atol(tableData[i]["parking_equip_id"].c_str());
        stuTableInfo.place_id               = atol(tableData[i]["place_id"].c_str());
        stuTableInfo.parking_area_id        = atol(tableData[i]["parking_area_id"].c_str());
        stuTableInfo.door_id                = atol(tableData[i]["door_id"].c_str());
        stuTableInfo.lane_id                = atol(tableData[i]["lane_id"].c_str());
        stuTableInfo.equipment_no           = tableData[i]["equipment_no"].c_str();
        stuTableInfo.equipment_name         = tableData[i]["equipment_name"].c_str();
        stuTableInfo.equipment_type         = tableData[i]["equipment_type"].c_str();
        stuTableInfo.equipment_type_name    = tableData[i]["equipment_type_name"].c_str();
        stuTableInfo.equipment_model        = tableData[i]["equipment_model"].c_str();
        stuTableInfo.manufacturer           = tableData[i]["manufacturer"].c_str();
        stuTableInfo.equipment_status       = tableData[i]["equipment_status"].c_str();
        stuTableInfo.third_parking_equip_id = tableData[i]["third_parking_equip_id"].c_str();
        stuTableInfo.operator_id            = atol(tableData[i]["operator_id"].c_str());
        stuTableInfo.channel                = atoi(tableData[i]["channel"].c_str());
        stuTableInfo.status                 = atoi(tableData[i]["status"].c_str());
        stuTableInfo.description            = tableData[i]["description"].c_str();
        stuTableInfo.create_time            = tableData[i]["create_time"].c_str();
        stuTableInfo.create_user            = atol(tableData[i]["create_user"].c_str());
        stuTableInfo.update_time            = tableData[i]["update_time"].c_str();
        stuTableInfo.update_user            = atol(tableData[i]["update_user"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingEquipment *sendMsg = new MsgParkingEquipment();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_ParkingEquipment_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_EQUIP;
    string strKeyId = KEY_PARKING_EQUIP;
    string strChgType;
    vecParkingEquipmentList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingEquipmentTab stuTableInfo;
        stuTableInfo.community_id     = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.parking_equip_id = atol(tableData[i]["parking_equip_id"].c_str());
		stuTableInfo.update_time      = tableData[i]["update_time"].c_str();
		
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingEquipment *sendMsg = new MsgParkingEquipment();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// 道闸与月卡授权: parking_equip_auth
int MsgDealer::Do_ParkingEquipAuth_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_EQUIP_AUTH;
    string strKeyId = KEY_PARKING_EQUIP_AUTH;
    string strChgType;
    vecParkingEquipAuthList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","equip_auth_id","lane_id","rel_id","operator_id","eff_date","exp_date","status","create_time",
							"update_time"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingEquipAuthTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equip_auth_id    = atol(tableData[i]["equip_auth_id"].c_str());
        stuTableInfo.lane_id          = atol(tableData[i]["lane_id"].c_str());
        stuTableInfo.rel_id           = atol(tableData[i]["rel_id"].c_str());
        stuTableInfo.operator_id      = atol(tableData[i]["operator_id"].c_str());
        stuTableInfo.eff_date         = tableData[i]["eff_date"].c_str();
        stuTableInfo.exp_date         = tableData[i]["exp_date"].c_str();
        stuTableInfo.status           = atoi(tableData[i]["status"].c_str());
        stuTableInfo.create_time      = tableData[i]["create_time"].c_str();
        stuTableInfo.update_time      = tableData[i]["update_time"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingEquipAuth *sendMsg = new MsgParkingEquipAuth();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_ParkingEquipAuth_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_EQUIP_AUTH;
    string strKeyId = KEY_PARKING_EQUIP_AUTH;
    string strChgType;
    vecParkingEquipAuthList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingEquipAuthTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equip_auth_id    = atol(tableData[i]["equip_auth_id"].c_str());
		stuTableInfo.update_time      = tableData[i]["update_time"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingEquipAuth *sendMsg = new MsgParkingEquipAuth();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 业主停车卡关系: bill_owner_parking_card_rel
int MsgDealer::Do_BillOwnerParkingCardRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD_REL;
    string strKeyId = KEY_PARKING_CARD_REL;
    string strChgType;
    vecBillOwnerParkingCardRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"rel_id","card_id","place_id","parking_area_id","car_id","create_date","status","update_date","community_id"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillOwnerParkingCardRelTab stuTableInfo;

        stuTableInfo.rel_id          = atol(tableData[i]["rel_id"].c_str());
        stuTableInfo.card_id         = atol(tableData[i]["card_id"].c_str());
        stuTableInfo.place_id        = atol(tableData[i]["place_id"].c_str());
        stuTableInfo.parking_area_id = atol(tableData[i]["parking_area_id"].c_str());
        stuTableInfo.car_id          = atol(tableData[i]["car_id"].c_str());
        stuTableInfo.create_date     = tableData[i]["create_date"].c_str();
        stuTableInfo.status          = atoi(tableData[i]["status"].c_str());
        stuTableInfo.update_date     = tableData[i]["update_date"].c_str();
		stuTableInfo.community_id    = atol(tableData[i]["community_id"].c_str());


        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgBillOwnerParkingCardRel *sendMsg = new MsgBillOwnerParkingCardRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_BillOwnerParkingCardRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD_REL;
    string strKeyId = KEY_PARKING_CARD_REL;
    string strChgType;
    vecBillOwnerParkingCardRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillOwnerParkingCardRelTab stuTableInfo;
        stuTableInfo.rel_id          = atol(tableData[i]["rel_id"].c_str());
        stuTableInfo.place_id        = atol(tableData[i]["place_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgBillOwnerParkingCardRel *sendMsg = new MsgBillOwnerParkingCardRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 月卡定义信息: bill_parking_card_def
int MsgDealer::Do_BillParkingCardDef_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD_DEF;
    string strKeyId = KEY_PARKING_CARD_DEF;
    string strChgType;
    vecBillParkingCardDefList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","card_type_id","organ_id","card_name","card_effictive_type","cycle","create_time",
							"update_time","card_type_code","unit_name","charge_status","costing","status","eff_date","exp_date",
							"parking_type","place_id"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillParkingCardDefTab stuTableInfo;
        stuTableInfo.community_id        = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.card_type_id        = atol(tableData[i]["card_type_id"].c_str());
        stuTableInfo.organ_id            = atol(tableData[i]["organ_id"].c_str());
        stuTableInfo.card_name           = tableData[i]["card_name"].c_str();
        stuTableInfo.card_effictive_type = atoi(tableData[i]["card_effictive_type"].c_str());
        stuTableInfo.cycle               = atoi(tableData[i]["cycle"].c_str());
        stuTableInfo.create_time         = tableData[i]["create_time"].c_str();
		stuTableInfo.update_time         = tableData[i]["update_time"].c_str();
        stuTableInfo.card_type_code      = tableData[i]["card_type_code"].c_str();
        stuTableInfo.unit_name           = tableData[i]["unit_name"].c_str();
        stuTableInfo.charge_status       = atoi(tableData[i]["charge_status"].c_str());
        stuTableInfo.costing             = tableData[i]["costing"].c_str();
        stuTableInfo.status              = atoi(tableData[i]["status"].c_str());
        stuTableInfo.eff_date            = tableData[i]["eff_date"].c_str();
        stuTableInfo.exp_date            = tableData[i]["exp_date"].c_str();
        stuTableInfo.parking_type        = atoi(tableData[i]["parking_type"].c_str());
        stuTableInfo.place_id            = atol(tableData[i]["place_id"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgBillParkingCardDef *sendMsg = new MsgBillParkingCardDef();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_BillParkingCardDef_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD_DEF;
    string strKeyId = KEY_PARKING_CARD_DEF;
    string strChgType;
    vecBillParkingCardDefList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillParkingCardDefTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.card_type_id = atol(tableData[i]["card_type_id"].c_str());
		stuTableInfo.update_time         = tableData[i]["update_time"].c_str();
		
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgBillParkingCardDef *sendMsg = new MsgBillParkingCardDef();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 设备类型信息: tb_uhome_equipment
int MsgDealer::Do_TbUhomeEquipment_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_TYPE;
    string strKeyId = KEY_EQUIP_TYPE;
    string strChgType;
    vecTbUhomeEquipmentList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"equipment_id","equipment_name","equipment_type","equipment_code","organ_id","up_equipment_id"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentTab stuTableInfo;

        stuTableInfo.equipment_id    = atol(tableData[i]["equipment_id"].c_str());
        stuTableInfo.equipment_name  = tableData[i]["equipment_name"].c_str();
        stuTableInfo.equipment_type  = tableData[i]["equipment_type"].c_str();
        stuTableInfo.equipment_code  = tableData[i]["equipment_code"].c_str();
        stuTableInfo.organ_id        = atol(tableData[i]["organ_id"].c_str());
        stuTableInfo.up_equipment_id = atol(tableData[i]["up_equipment_id"].c_str());

        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipment *sendMsg = new MsgTbUhomeEquipment();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	// 没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeEquipment_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_TYPE;
    string strKeyId = KEY_EQUIP_TYPE;
    string strChgType;
    vecTbUhomeEquipmentList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentTab stuTableInfo;
        stuTableInfo.equipment_id = atol(tableData[i]["equipment_id"].c_str());
        stuTableInfo.organ_id     = atol(tableData[i]["organ_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipment *sendMsg = new MsgTbUhomeEquipment();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	// 没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 设备属性: tb_uhome_equipment_attr
int MsgDealer::Do_TbUhomeEquipmentAttr_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_ATTR;
    string strKeyId = KEY_EQUIP_ATTR;
    string strChgType;
    vecTbUhomeEquipmentAttrList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"equipment_attr_id","equipment_attr_name","equipment_attr_type","equipment_attr_code","equipment_attr_src_type",
							"organ_id"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentAttrTab stuTableInfo;

        stuTableInfo.equipment_attr_id       = atol(tableData[i]["equipment_attr_id"].c_str());
        stuTableInfo.equipment_attr_name     = tableData[i]["equipment_attr_name"].c_str();
        stuTableInfo.equipment_attr_type     = atoi(tableData[i]["equipment_attr_type"].c_str());
        stuTableInfo.equipment_attr_code     = tableData[i]["equipment_attr_code"].c_str();
        stuTableInfo.equipment_attr_src_type = atoi(tableData[i]["equipment_attr_src_type"].c_str());
        stuTableInfo.organ_id                = atol(tableData[i]["organ_id"].c_str());

        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentAttr *sendMsg = new MsgTbUhomeEquipmentAttr();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	// 没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeEquipmentAttr_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_ATTR;
    string strKeyId = KEY_EQUIP_ATTR;
    string strChgType;
    vecTbUhomeEquipmentAttrList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentAttrTab stuTableInfo;
        stuTableInfo.equipment_attr_id = atol(tableData[i]["equipment_attr_id"].c_str());
        stuTableInfo.organ_id          = atol(tableData[i]["organ_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentAttr *sendMsg = new MsgTbUhomeEquipmentAttr();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	// 没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 设备属性值: tb_uhome_equipment_attr_val
int MsgDealer::Do_TbUhomeEquipmentAttrVal_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_ATTR_VAL;
    string strKeyId = KEY_EQUIP_ATTR_VAL;
    string strChgType;
    vecTbUhomeEquipmentAttrValList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"equipment_attr_val_id","equipment_attr_value","equipment_attr_val_code"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentAttrValTab stuTableInfo;

        stuTableInfo.equipment_attr_val_id   = atol(tableData[i]["equipment_attr_val_id"].c_str());
        stuTableInfo.equipment_attr_value    = tableData[i]["equipment_attr_value"].c_str();
        stuTableInfo.equipment_attr_val_code = tableData[i]["equipment_attr_val_code"].c_str();

        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentAttrVal *sendMsg = new MsgTbUhomeEquipmentAttrVal();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	// 没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeEquipmentAttrVal_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_ATTR_VAL;
    string strKeyId = KEY_EQUIP_ATTR_VAL;
    string strChgType;
    vecTbUhomeEquipmentAttrValList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentAttrValTab stuTableInfo;
        stuTableInfo.equipment_attr_val_id   = atol(tableData[i]["equipment_attr_val_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentAttrVal *sendMsg = new MsgTbUhomeEquipmentAttrVal();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	// 没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 设备实例信息: tb_uhome_equipment_inst
int MsgDealer::Do_TbUhomeEquipmentInst_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_INST;
    string strKeyId = KEY_EQUIP_INST;
    string strChgType;
    vecTbUhomeEquipmentInstList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"organ_id","equipment_inst_id","equipment_id","equipment_inst_type","equipment_inst_code","equipment_inst_name",
						"equipment_inst_brand","equipment_inst_size_l","equipment_inst_size_w","equipment_inst_size_h","equipment_inst_model",
						"equipment_inst_desc","equipment_inst_status","up_equipment_inst_id","equipment_inst_price","equipment_count",
						"house_id","position","img_path","check_type","exp_date","max_val","operat_user_id","manage_user_id","community_id",
						"equipment_supplier_id", "equipment_supplier_con", "equipment_supplier_phone", "factory_date", "equipment_area_id",
						"device_id", "vendor", "operat_user_name", "manage_user_name"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentInstTab stuTableInfo;

        stuTableInfo.organ_id              = atol(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_id     = atol(tableData[i]["equipment_inst_id"].c_str());
        stuTableInfo.equipment_id          = atol(tableData[i]["equipment_id"].c_str());
        stuTableInfo.equipment_inst_type   = tableData[i]["equipment_inst_type"].c_str();
        stuTableInfo.equipment_inst_code   = tableData[i]["equipment_inst_code"].c_str();
        stuTableInfo.equipment_inst_name   = tableData[i]["equipment_inst_name"].c_str();
        stuTableInfo.equipment_inst_brand  = tableData[i]["equipment_inst_brand"].c_str();
        stuTableInfo.equipment_inst_size_l = tableData[i]["equipment_inst_size_l"].c_str();
        stuTableInfo.equipment_inst_size_w = tableData[i]["equipment_inst_size_w"].c_str();
        stuTableInfo.equipment_inst_size_h = tableData[i]["equipment_inst_size_h"].c_str();
        stuTableInfo.equipment_inst_model  = tableData[i]["equipment_inst_model"].c_str();
        stuTableInfo.equipment_inst_desc   = tableData[i]["equipment_inst_desc"].c_str();
        stuTableInfo.equipment_inst_status = atoi(tableData[i]["equipment_inst_status"].c_str());
        stuTableInfo.up_equipment_inst_id  = atol(tableData[i]["up_equipment_inst_id"].c_str());
        stuTableInfo.equipment_inst_price  = tableData[i]["equipment_inst_price"].c_str();
        stuTableInfo.equipment_count       = atoi(tableData[i]["equipment_count"].c_str());
        stuTableInfo.house_id              = atol(tableData[i]["house_id"].c_str());
        stuTableInfo.position              = tableData[i]["position"].c_str();
        stuTableInfo.img_path              = tableData[i]["img_path"].c_str();
        stuTableInfo.check_type            = tableData[i]["check_type"].c_str();
        stuTableInfo.exp_date              = tableData[i]["exp_date"].c_str();
        stuTableInfo.max_val               = tableData[i]["max_val"].c_str();
        stuTableInfo.operat_user_id        = atol(tableData[i]["operat_user_id"].c_str());
        stuTableInfo.manage_user_id        = atol(tableData[i]["manage_user_id"].c_str());
        stuTableInfo.community_id          = atol(tableData[i]["community_id"].c_str());

		stuTableInfo.equipment_supplier_id = tableData[i]["equipment_supplier_id"].c_str();	//供应商id
		stuTableInfo.equipment_supplier_con = tableData[i]["equipment_supplier_con"].c_str();	//供应商联系人
		stuTableInfo.equipment_supplier_phone = tableData[i]["equipment_supplier_phone"].c_str();	//供应商电话
		stuTableInfo.factory_date = tableData[i]["factory_date"];	//出厂日期
		stuTableInfo.install_date = tableData[i]["install_date"];	//安装日期
		stuTableInfo.equipment_area_id = tableData[i]["equipment_area_id"];	//设备区域id
		stuTableInfo.equipment_area_name = tableData[i]["equipment_area_name"];	//设备区域id
		stuTableInfo.device_id = tableData[i]["device_id"];	//外部设备ID
		stuTableInfo.vendor = tableData[i]["vendor"];	//设备采集供应商
		stuTableInfo.operat_user_name = tableData[i]["operat_user_name"];	//设备负责人名称
		stuTableInfo.manage_user_name = tableData[i]["manage_user_name"];	//设备管理人名称

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentInst *sendMsg = new MsgTbUhomeEquipmentInst();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeEquipmentInst_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_INST;
    string strKeyId = KEY_EQUIP_INST;
    string strChgType;
    vecTbUhomeEquipmentInstList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentInstTab stuTableInfo;
        stuTableInfo.organ_id = atol(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_id = atol(tableData[i]["equipment_inst_id"].c_str());
        stuTableInfo.community_id      = atol(tableData[i]["community_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentInst *sendMsg = new MsgTbUhomeEquipmentInst();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 设备实例属性: tb_uhome_equipment_inst_attr
int MsgDealer::Do_TbUhomeEquipInstAttr_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_INST_ATTR;
    string strKeyId = KEY_EQUIP_INST_ATTR;
    string strChgType;
    vecTbUhomeEquipmentInstAttrList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"organ_id","equipment_inst_attr_id","equipment_inst_id","equipment_attr_id","equipment_attr_value","community_id"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentInstAttrTab stuTableInfo;

        stuTableInfo.organ_id               = atol(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_attr_id = atol(tableData[i]["equipment_inst_attr_id"].c_str());
        stuTableInfo.equipment_inst_id      = atol(tableData[i]["equipment_inst_id"].c_str());
        stuTableInfo.equipment_attr_id      = atol(tableData[i]["equipment_attr_id"].c_str());
        stuTableInfo.equipment_attr_value   = tableData[i]["equipment_attr_value"].c_str();
        stuTableInfo.community_id           = atol(tableData[i]["community_id"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentInstAttr *sendMsg = new MsgTbUhomeEquipmentInstAttr();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeEquipInstAttr_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_INST_ATTR;
    string strKeyId = KEY_EQUIP_INST_ATTR;
    string strChgType;
    vecTbUhomeEquipmentInstAttrList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentInstAttrTab stuTableInfo;
        stuTableInfo.organ_id = atol(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_attr_id = atol(tableData[i]["equipment_inst_attr_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentInstAttr *sendMsg = new MsgTbUhomeEquipmentInstAttr();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 设备实例关系信息: equipment_inst_rel
int MsgDealer::Do_EquipmentInstRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_INST_REL;
    string strKeyId = KEY_EQUIP_INST_REL;
    string strChgType;
    vecEquipmentInstRelList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"organ_id","equipment_inst_rel_id","equipment_inst_a_id","equipment_inst_z_id","rel_type","status","mod_time",
							"crt_time","community_id"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipmentInstRelTab stuTableInfo;

        stuTableInfo.organ_id              = atol(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_rel_id = atol(tableData[i]["equipment_inst_rel_id"].c_str());
        stuTableInfo.equipment_inst_a_id   = atol(tableData[i]["equipment_inst_a_id"].c_str());
        stuTableInfo.equipment_inst_z_id   = atol(tableData[i]["equipment_inst_z_id"].c_str());
        stuTableInfo.rel_type              = atoi(tableData[i]["rel_type"].c_str());
        stuTableInfo.status                = tableData[i]["status"].c_str();
        stuTableInfo.mod_time              = tableData[i]["mod_time"].c_str();
        stuTableInfo.crt_time              = tableData[i]["crt_time"].c_str();
        stuTableInfo.community_id          = atol(tableData[i]["community_id"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgEquipmentInstRel *sendMsg = new MsgEquipmentInstRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_EquipmentInstRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_INST_REL;
    string strKeyId = KEY_EQUIP_INST_REL;
    string strChgType;
    vecEquipmentInstRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipmentInstRelTab stuTableInfo;
        stuTableInfo.organ_id = atol(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_rel_id = atol(tableData[i]["equipment_inst_rel_id"].c_str());
		stuTableInfo.mod_time              = tableData[i]["mod_time"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgEquipmentInstRel *sendMsg = new MsgEquipmentInstRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 门禁: tb_uhome_door
int MsgDealer::Do_TbUhomeDoor_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_DOOR;
    string strKeyId = KEY_DOOR;
    string strChgType;
    vecTbUhomeDoorList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","door_id","build_id","name","flag","description","create_time","update_time","door_id_str",
							"unit_name","syn_time","door_type","status","ssid","deviceid","devicetype"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeDoorTab stuTableInfo;

        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.door_id      = atol(tableData[i]["door_id"].c_str());
        stuTableInfo.build_id     = atol(tableData[i]["build_id"].c_str());
        stuTableInfo.name         = tableData[i]["name"].c_str();
        stuTableInfo.flag         = atoi(tableData[i]["flag"].c_str());
        stuTableInfo.description  = tableData[i]["description"].c_str();
        stuTableInfo.create_time  = tableData[i]["create_time"].c_str();
        stuTableInfo.update_time  = tableData[i]["update_time"].c_str();
        stuTableInfo.door_id_str  = tableData[i]["door_id_str"].c_str();
        stuTableInfo.unit_name    = tableData[i]["unit_name"].c_str();
        stuTableInfo.syn_time     = tableData[i]["syn_time"].c_str();
        stuTableInfo.door_type    = atoi(tableData[i]["door_type"].c_str());
        stuTableInfo.status       = atoi(tableData[i]["status"].c_str());
        stuTableInfo.ssid         = tableData[i]["ssid"].c_str();
        stuTableInfo.deviceid     = tableData[i]["deviceid"].c_str();
        stuTableInfo.devicetype   = tableData[i]["devicetype"].c_str();
        stuTableInfo.door_id_str    = tableData[i]["door_id_str"].c_str();  

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeDoor *sendMsg = new MsgTbUhomeDoor();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeDoor_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_DOOR;
    string strKeyId = KEY_DOOR;
    string strChgType;
    vecTbUhomeDoorList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeDoorTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.door_id = atol(tableData[i]["door_id"].c_str());
		stuTableInfo.update_time  = tableData[i]["update_time"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeDoor *sendMsg = new MsgTbUhomeDoor();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// 门禁授权: tb_uhome_user_access
int MsgDealer::Do_TbUhomeUserAccess_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_DOOR_AUTH;
    string strKeyId = KEY_DOOR_AUTH;
    string strChgType;
    vecTbUhomeUserAccessList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","access_id","user_id","tel","build_id","status","start_time","end_time","create_person",
							"create_time","door_id","user_type"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeUserAccessTab stuTableInfo;

        stuTableInfo.community_id  = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.access_id     = atol(tableData[i]["access_id"].c_str());
        stuTableInfo.user_id       = atol(tableData[i]["user_id"].c_str());
        stuTableInfo.tel           = tableData[i]["tel"].c_str();
        stuTableInfo.build_id      = atol(tableData[i]["build_id"].c_str());
        stuTableInfo.status        = atoi(tableData[i]["status"].c_str());
        stuTableInfo.start_time    = tableData[i]["start_time"].c_str();
        stuTableInfo.end_time      = tableData[i]["end_time"].c_str();
        stuTableInfo.create_person = tableData[i]["create_person"].c_str();
        stuTableInfo.create_time   = tableData[i]["create_time"].c_str();
        stuTableInfo.door_id       = atol(tableData[i]["door_id"].c_str());
        stuTableInfo.user_type     = atoi(tableData[i]["user_type"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeUserAccess *sendMsg = new MsgTbUhomeUserAccess();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeUserAccess_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_DOOR_AUTH;
    string strKeyId = KEY_DOOR_AUTH;
    string strChgType;
    vecTbUhomeUserAccessList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeUserAccessTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.access_id = atol(tableData[i]["access_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeUserAccess *sendMsg = new MsgTbUhomeUserAccess();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// 管家与区域关系: tb_uhome_user_area_rel
int MsgDealer::Do_TbUhomeUserAreaRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_USERAREA_REL;
    string strKeyId = KEY_USERAREA_REL;
    string strChgType;
    vecTbUhomeUserAreaRelList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"rel_id","user_id","area_id","created_at","created_by"};
	
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeUserAreaRelTab stuTableInfo;

        stuTableInfo.rel_id     = atol(tableData[i]["rel_id"].c_str());
        stuTableInfo.user_id    = atol(tableData[i]["user_id"].c_str());
        stuTableInfo.area_id    = atol(tableData[i]["area_id"].c_str());
        stuTableInfo.created_at = tableData[i]["created_at"].c_str();
        stuTableInfo.created_by = atol(tableData[i]["created_by"].c_str());

        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeUserAreaRel *sendMsg = new MsgTbUhomeUserAreaRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
			
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeUserAreaRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_USERAREA_REL;
    string strKeyId = KEY_USERAREA_REL;
    string strChgType;
    vecTbUhomeUserAreaRelList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeUserAreaRelTab stuTableInfo;
        stuTableInfo.rel_id     = atol(tableData[i]["rel_id"].c_str());
        stuTableInfo.user_id    = atol(tableData[i]["user_id"].c_str());
        stuTableInfo.area_id    = atol(tableData[i]["area_id"].c_str());
        stuTableInfo.created_at = tableData[i]["created_at"].c_str();
        stuTableInfo.created_by = atol(tableData[i]["created_by"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeUserAreaRel *sendMsg = new MsgTbUhomeUserAreaRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

// 车辆信息: tb_uhome_car_info
int MsgDealer::Do_TbUhomeCarInfo_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CAR_INF;
    string strKeyId = KEY_CAR_INF;
    string strChgType;
    vecTbUhomeCarInfoList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

	static const set<string> fieldset = {"community_id","car_id","house_id","user_name","room_no","car_select_flag","car_no","car_colour","car_brand",
							"tel_no","eff_date","exp_date","create_date","operator_id","status","car_user_id","is_owner","build_id",
							"unit_id","lock_status","black_flag","black_reason","black_start_time","black_end_time","car_type","car_no_colour",
							"identity_card_upside","identity_card_backside","driving_license_upside","driving_license_baclkside"};
    // 解析表数据
    TableData tableData;
    parseAfterColumnData(rowChgBody, tableData,fieldset);
	
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;	
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeCarInfoTab stuTableInfo;

        stuTableInfo.community_id     = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.car_id           = atol(tableData[i]["car_id"].c_str());
        stuTableInfo.house_id         = atol(tableData[i]["house_id"].c_str());
        stuTableInfo.user_name        = tableData[i]["user_name"].c_str();
        stuTableInfo.room_no          = tableData[i]["room_no"].c_str();
        stuTableInfo.car_select_flag  = atoi(tableData[i]["car_select_flag"].c_str());
        stuTableInfo.car_no           = tableData[i]["car_no"].c_str();
        stuTableInfo.car_colour       = tableData[i]["car_colour"].c_str();
        stuTableInfo.car_brand        = tableData[i]["car_brand"].c_str();
        stuTableInfo.tel_no           = tableData[i]["tel_no"].c_str();
        stuTableInfo.eff_date         = tableData[i]["eff_date"].c_str();
        stuTableInfo.exp_date         = tableData[i]["exp_date"].c_str();
        stuTableInfo.create_date      = tableData[i]["create_date"].c_str();
        stuTableInfo.operator_id      = atol(tableData[i]["operator_id"].c_str());
        stuTableInfo.status           = atoi(tableData[i]["status"].c_str());
        stuTableInfo.car_user_id      = atol(tableData[i]["car_user_id"].c_str());
        stuTableInfo.is_owner         = atoi(tableData[i]["is_owner"].c_str());
        stuTableInfo.build_id         = atol(tableData[i]["build_id"].c_str());
        stuTableInfo.unit_id          = atol(tableData[i]["unit_id"].c_str());
        stuTableInfo.lock_status      = atoi(tableData[i]["lock_status"].c_str());
        stuTableInfo.black_flag       = atoi(tableData[i]["black_flag"].c_str());
        stuTableInfo.black_reason     = tableData[i]["black_reason"].c_str();
        stuTableInfo.black_start_time = tableData[i]["black_start_time"].c_str();
        stuTableInfo.black_end_time   = tableData[i]["black_end_time"].c_str();
		stuTableInfo.car_type         = atoi(tableData[i]["car_type"].c_str());
        stuTableInfo.car_no_colour    = tableData[i]["car_no_colour"].c_str();
		stuTableInfo.identity_card_upside = tableData[i]["identity_card_upside"].c_str();
        stuTableInfo.identity_card_backside   = tableData[i]["identity_card_backside"].c_str();
		stuTableInfo.driving_license_upside     = tableData[i]["driving_license_upside"].c_str();
        stuTableInfo.driving_license_baclkside    = tableData[i]["driving_license_baclkside"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeCarInfo *sendMsg = new MsgTbUhomeCarInfo();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeCarInfo_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CAR_INF;
    string strKeyId = KEY_CAR_INF;
    string strChgType;
    vecTbUhomeCarInfoList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeCarInfoTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.car_id = atol(tableData[i]["car_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeCarInfo *sendMsg = new MsgTbUhomeCarInfo();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 客户与电梯门禁关系
// 员工与电梯关系
// 员工与门禁关系

// 车场区域: tb_uhome_place_area
int MsgDealer::Do_TbUhomePlaceArea_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PLACE_AREA;
    string strKeyId = KEY_PLACE_AREA;
    string strChgType;
    vecTbUhomePlaceAreaList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"parking_area_id",      //
			"place_id",     //
			"name", //
			"code", //
			"area_posi_nums",       //
			"floor",        //
			"area", //
			"parking_flag", //
			"charging_standard",    //
			"status",       //
			"description",  //
			"thread_parking_area_id",       //
			"permit_cards", //
			"create_time",  //
			"create_user",  //
			"update_time",  //
			"update_user",  //
			"parent_area_id",       //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomePlaceAreaTab stuTableInfo;

        stuTableInfo.parking_area_id        = atol(tableData[i]["parking_area_id"].c_str());
        stuTableInfo.place_id               = atol(tableData[i]["place_id"].c_str());
        stuTableInfo.name                   = tableData[i]["name"].c_str();
        stuTableInfo.code                   = tableData[i]["code"].c_str();
        stuTableInfo.area_posi_nums         = atoi(tableData[i]["area_posi_nums"].c_str());
        stuTableInfo.floor                  = tableData[i]["floor"].c_str();
        stuTableInfo.area                   = tableData[i]["area"].c_str();
        stuTableInfo.parking_flag           = atoi(tableData[i]["parking_flag"].c_str());
        stuTableInfo.charging_standard      = tableData[i]["charging_standard"].c_str();
        stuTableInfo.status                 = atoi(tableData[i]["status"].c_str());
        stuTableInfo.description            = tableData[i]["description"].c_str();
        stuTableInfo.thread_parking_area_id = tableData[i]["thread_parking_area_id"].c_str();
        stuTableInfo.permit_cards           = atoi(tableData[i]["permit_cards"].c_str());
        stuTableInfo.create_time            = tableData[i]["create_time"].c_str();
        stuTableInfo.create_user            = atol(tableData[i]["create_user"].c_str());
        stuTableInfo.update_time            = tableData[i]["update_time"].c_str();
        stuTableInfo.update_user            = atol(tableData[i]["update_user"].c_str());
		stuTableInfo.parent_area_id         = atol(tableData[i]["parent_area_id"].c_str());

        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomePlaceArea *sendMsg = new MsgTbUhomePlaceArea();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	
	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomePlaceArea_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PLACE_AREA;
    string strKeyId = KEY_PLACE_AREA;
    string strChgType;
    vecTbUhomePlaceAreaList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomePlaceAreaTab stuTableInfo;
        stuTableInfo.parking_area_id = atol(tableData[i]["parking_area_id"].c_str());
        stuTableInfo.place_id        = atol(tableData[i]["place_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomePlaceArea *sendMsg = new MsgTbUhomePlaceArea();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 车道: parking_lane
int MsgDealer::Do_ParkingLane_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_LANE;
    string strKeyId = KEY_PARKING_LANE;
    string strChgType;
    vecParkingLaneList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"lane_id",      //
			"parking_area_id",      //
			"door_id",      //
			"place_id",     //
			"lane_name",    //
			"lane_code",    //
			"third_lane_id",        //
			"create_time",  //
			"create_user",  //
			"update_time",  //
			"update_user",  //
			"status",       //
			"description",  //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingLaneTab stuTableInfo;

        stuTableInfo.community_id  = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.lane_id        = atol(tableData[i]["lane_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] lane_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.lane_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.parking_area_id = atol(tableData[i]["parking_area_id"].c_str());
        stuTableInfo.door_id         = atol(tableData[i]["door_id"].c_str());
        stuTableInfo.place_id        = atol(tableData[i]["place_id"].c_str());
        stuTableInfo.lane_name       = tableData[i]["lane_name"].c_str();
        stuTableInfo.lane_code       = tableData[i]["lane_code"].c_str();
        stuTableInfo.third_lane_id   = tableData[i]["third_lane_id"].c_str();
        stuTableInfo.create_time     = tableData[i]["create_time"].c_str();
        stuTableInfo.create_user     = atol(tableData[i]["create_user"].c_str());
        stuTableInfo.update_time     = tableData[i]["update_time"].c_str();
        stuTableInfo.update_user     = atol(tableData[i]["update_user"].c_str());
        stuTableInfo.status          = atoi(tableData[i]["status"].c_str());
        stuTableInfo.description     = tableData[i]["description"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingLane *sendMsg = new MsgParkingLane();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_ParkingLane_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_LANE;
    string strKeyId = KEY_PARKING_LANE;
    string strChgType;
    vecParkingLaneList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingLaneTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.lane_id      = atol(tableData[i]["lane_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] lane_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.lane_id, g_vCommIdList.getReaderData().size());
            continue;
        }

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingLane *sendMsg = new MsgParkingLane();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 出入口: parking_door
int MsgDealer::Do_ParkingDoor_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_DOOR;
    string strKeyId = KEY_PARKING_DOOR;
    string strChgType;
    vecParkingDoorList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"door_id",      //
			"place_id",     //
			"sentry_id",    //
			"parking_area_id",      //
			"door_name",    //
			"door_code",    //
			"door_type",    //
			"third_door_id",        //
			"create_time",  //
			"create_user",  //
			"update_time",  //
			"update_user",  //
			"status",       //
			"description",  //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingDoorTab stuTableInfo;

        stuTableInfo.community_id    = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.door_id         = atol(tableData[i]["door_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] door_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.door_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.place_id        = atol(tableData[i]["place_id"].c_str());
        stuTableInfo.sentry_id       = atol(tableData[i]["sentry_id"].c_str());
        stuTableInfo.parking_area_id = atol(tableData[i]["parking_area_id"].c_str());
        stuTableInfo.door_name       = tableData[i]["door_name"].c_str();
        stuTableInfo.door_code       = tableData[i]["door_code"].c_str();
        stuTableInfo.door_type       = atoi(tableData[i]["door_type"].c_str());
        stuTableInfo.third_door_id   = tableData[i]["third_door_id"].c_str();
        stuTableInfo.create_time    = tableData[i]["create_time"].c_str();
        stuTableInfo.create_user    = atol(tableData[i]["create_user"].c_str());
        stuTableInfo.update_time    = tableData[i]["update_time"].c_str();
        stuTableInfo.update_user    = atol(tableData[i]["update_user"].c_str());
        stuTableInfo.status         = atoi(tableData[i]["status"].c_str());
        stuTableInfo.description    = tableData[i]["description"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingDoor *sendMsg = new MsgParkingDoor();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_ParkingDoor_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_DOOR;
    string strKeyId = KEY_PARKING_DOOR;
    string strChgType;
    vecParkingDoorList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingDoorTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.door_id = atol(tableData[i]["door_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] door_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.door_id, g_vCommIdList.getReaderData().size());
            continue;
        }

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingDoor *sendMsg = new MsgParkingDoor();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 47-设备属性与属性值关系: tb_uhome_equipment_attr_val_rel
int MsgDealer::Do_TbUhomeEquipAttrValRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_ATTR_VAL_REL;
    string strKeyId = KEY_EQUIP_ATTR_VAL_REL;
    string strChgType;
    vecTbUhomeEquipmentAttrValRelList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"equipment_attr_val_rel_id",    //
			"equipment_attr_id",    //
			"equipment_attr_val_id",        //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentAttrValRelTab stuTableInfo;
        stuTableInfo.equipment_attr_val_rel_id = atol(tableData[i]["equipment_attr_val_rel_id"].c_str());
        stuTableInfo.equipment_attr_id         = atol(tableData[i]["equipment_attr_id"].c_str());
        stuTableInfo.equipment_attr_val_id     = atol(tableData[i]["equipment_attr_val_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentAttrValRel *sendMsg = new MsgTbUhomeEquipmentAttrValRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeEquipAttrValRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_ATTR_VAL_REL;
    string strKeyId = KEY_EQUIP_ATTR_VAL_REL;
    string strChgType;
    vecTbUhomeEquipmentAttrValRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentAttrValRelTab stuTableInfo;
        stuTableInfo.equipment_attr_val_rel_id = atol(tableData[i]["equipment_attr_val_rel_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentAttrValRel *sendMsg = new MsgTbUhomeEquipmentAttrValRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 48-设备与属性关系: tb_uhome_equipment_attr_rel
int MsgDealer::Do_TbUhomeEquipAttrRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_ATTR_REL;
    string strKeyId = KEY_EQUIP_ATTR_REL;
    string strChgType;
    vecTbUhomeEquipmentAttrRelList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"equipment_attr_val_rel_id",    //
			"equipment_id", //
			"equipment_attr_id",    //
			"organ_id",     //
			"equipment_template_id",        //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentAttrRelTab stuTableInfo;
        stuTableInfo.equipment_attr_val_rel_id = atol(tableData[i]["equipment_attr_val_rel_id"].c_str());
        stuTableInfo.equipment_id              = atol(tableData[i]["equipment_id"].c_str());
        stuTableInfo.equipment_attr_id         = atol(tableData[i]["equipment_attr_id"].c_str());
        stuTableInfo.organ_id                  = atol(tableData[i]["organ_id"].c_str());
        stuTableInfo.equipment_template_id     = atol(tableData[i]["equipment_template_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentAttrRel *sendMsg = new MsgTbUhomeEquipmentAttrRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TbUhomeEquipAttrRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_ATTR_REL;
    string strKeyId = KEY_EQUIP_ATTR_REL;
    string strChgType;
    vecTbUhomeEquipmentAttrRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeEquipmentAttrRelTab stuTableInfo;
        stuTableInfo.equipment_attr_val_rel_id = atol(tableData[i]["equipment_attr_val_rel_id"].c_str());
        stuTableInfo.equipment_id              = atol(tableData[i]["equipment_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgTbUhomeEquipmentAttrRel *sendMsg = new MsgTbUhomeEquipmentAttrRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 停车卡: bill_parking_card
int MsgDealer::Do_BillParkingCard_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD;
    string strKeyId = KEY_PARKING_CARD;
    string strChgType;
    vecBillParkingCardList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"card_id",      //
			"card_type_id", //
			"eff_date",     //
			"exp_date",     //
			"card_code",    //
			"card_name",    //
			"status",       //
			"operator_id",  //
			"create_date",  //
			"update_time",  //
			"status_change_time",   // 月卡状态改变时间
			"use_eff_date", // 月卡充值使用生效时间
			"use_exp_date", // 月卡充值使用失效时间
			"seq_id",       // 录入渠道
			"state",        // 费率ID
			"rel_nums",     // 月卡状态
			"fix_parking",  // 关联次数
			"cust_id",      // 是否固定车位
			"channel",      // 业主ID
			"parking_id",   // 车位ID
			"place_id",     // 车场ID
			"apply_date",   //
			"pay_month",    //
			"hope_effect_date",     //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillParkingCardTab stuTableInfo;

        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.card_id      = atol(tableData[i]["card_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] card_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.card_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.card_type_id = atol(tableData[i]["card_type_id"].c_str());
        stuTableInfo.eff_date     = tableData[i]["eff_date"].c_str();
        stuTableInfo.exp_date     = tableData[i]["exp_date"].c_str();
        stuTableInfo.card_code    = tableData[i]["card_code"].c_str();
        stuTableInfo.card_name    = tableData[i]["card_name"].c_str();
        stuTableInfo.status       = atoi(tableData[i]["status"].c_str());
        stuTableInfo.operator_id  = atol(tableData[i]["operator_id"].c_str());
        stuTableInfo.create_date  = tableData[i]["create_date"].c_str();
        stuTableInfo.update_time  = tableData[i]["update_time"].c_str();

		stuTableInfo.status_change_time = tableData[i]["status_change_time"].c_str();	// 月卡状态改变时间
		stuTableInfo.use_eff_date = tableData[i]["use_eff_date"].c_str();		// 月卡充值使用生效时间
		stuTableInfo.use_exp_date = tableData[i]["use_exp_date"].c_str();		// 月卡充值使用失效时间
		stuTableInfo.seq_id = atol(tableData[i]["seq_id"].c_str());			   // 录入渠道
		stuTableInfo.state = atoi(tableData[i]["state"].c_str());					// 费率ID
		stuTableInfo.rel_nums = atoi(tableData[i]["rel_nums"].c_str());			   // 月卡状态
		stuTableInfo.fix_parking = atoi(tableData[i]["fix_parking"].c_str());		   // 关联次数
		stuTableInfo.cust_id = atol(tableData[i]["cust_id"].c_str());			   // 是否固定车位
		stuTableInfo.channel = tableData[i]["channel"].c_str(); 		          // 业主ID
		/*begin: mod by wanghao 2018/7/23 for 一卡多位需求[2326],车位ID改为车位ID列表 */
		stuTableInfo.parking_ids = tableData[i]["parking_id"];		              // 车位ID
		/*end: mod by wanghao 2018/7/23 for 一卡多位需求[2326],车位ID改为车位ID列表 */
		stuTableInfo.place_id = atol(tableData[i]["place_id"].c_str());			   // 车场ID 
		stuTableInfo.apply_date = tableData[i]["apply_date"].c_str();		
		stuTableInfo.pay_month = atoi(tableData[i]["pay_month"].c_str());	
		stuTableInfo.hope_effect_date = tableData[i]["hope_effect_date"].c_str();	

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
         LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgBillParkingCard *sendMsg = new MsgBillParkingCard();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_BillParkingCard_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD;
    string strKeyId = KEY_PARKING_CARD;
    string strChgType;
    vecBillParkingCardList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillParkingCardTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.card_id      = atol(tableData[i]["card_id"].c_str());
		stuTableInfo.update_time  = tableData[i]["update_time"].c_str();
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] card_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.card_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgBillParkingCard *sendMsg = new MsgBillParkingCard();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 卡类型授权: parking_card_type_auth
int MsgDealer::Do_ParkingCardTypeAuth_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD_TYPE_AUTH;
    string strKeyId = KEY_PARKING_CARD_TYPE_AUTH;
    string strChgType;
    vecParkingCardTypeAuthList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"card_type_auth_id",    //
			"card_type_id", //
			"lane_id",      //
			"eff_date",     //
			"exp_date",     //
			"status",       //
			"create_time",  //
			"create_user",  //
			"update_time",  //
			"update_user",  //
			"place_id",     //
			"parking_area_id",      //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingCardTypeAuthTab stuTableInfo;
        stuTableInfo.community_id      = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.card_type_auth_id = atol(tableData[i]["card_type_auth_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] card_type_auth_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.card_type_auth_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.card_type_id      = atol(tableData[i]["card_type_id"].c_str());
        stuTableInfo.lane_id           = atol(tableData[i]["lane_id"].c_str());
        stuTableInfo.eff_date          = tableData[i]["eff_date"].c_str();
        stuTableInfo.exp_date          = tableData[i]["exp_date"].c_str();
        stuTableInfo.status            = atoi(tableData[i]["status"].c_str());
        stuTableInfo.create_time       = tableData[i]["create_time"].c_str();
        stuTableInfo.create_user       = atol(tableData[i]["create_user"].c_str());
        stuTableInfo.update_time       = tableData[i]["update_time"].c_str();
        stuTableInfo.update_user       = atol(tableData[i]["update_user"].c_str());
		stuTableInfo.place_id          = atol(tableData[i]["place_id"].c_str());
		stuTableInfo.parking_area_id   = atol(tableData[i]["parking_area_id"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingCardTypeAuth *sendMsg = new MsgParkingCardTypeAuth();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_ParkingCardTypeAuth_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD_TYPE_AUTH;
    string strKeyId = KEY_PARKING_CARD_TYPE_AUTH;
    string strChgType;
    vecParkingCardTypeAuthList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingCardTypeAuthTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.card_type_auth_id = atol(tableData[i]["card_type_auth_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] card_type_auth_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.card_type_auth_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingCardTypeAuth *sendMsg = new MsgParkingCardTypeAuth();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 岗亭信息 parking_sentry
int MsgDealer::Do_ParkingSentry_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_SENTRY;
    string strKeyId = KEY_PARKING_SENTRY;
    string strChgType;
    vecParkingSentryList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"sentry_id",    //
			"place_id",     //
			"parking_area_id",      //
			"sentry_name",  //
			"sentry_code",  //
			"status",       //
			"third_sentry_id",      //
			"description",  //
			"create_time",  //
			"create_user",  //
			"update_time",  //
			"update_user",  //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingSentryTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.sentry_id    = atol(tableData[i]["sentry_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] sentry_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.sentry_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.place_id        = atol(tableData[i]["place_id"].c_str());
        stuTableInfo.parking_area_id = atol(tableData[i]["parking_area_id"].c_str());
        stuTableInfo.sentry_name     = tableData[i]["sentry_name"].c_str();
        stuTableInfo.sentry_code     = tableData[i]["sentry_code"].c_str();
        stuTableInfo.status          = atoi(tableData[i]["status"].c_str());
        stuTableInfo.third_sentry_id = tableData[i]["third_sentry_id"].c_str();
        stuTableInfo.description     = tableData[i]["description"].c_str();
        stuTableInfo.create_time     = tableData[i]["create_time"].c_str();
        stuTableInfo.create_user     = atol(tableData[i]["create_user"].c_str());
        stuTableInfo.update_time     = tableData[i]["update_time"].c_str();
        stuTableInfo.update_user     = atol(tableData[i]["update_user"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingSentry *sendMsg = new MsgParkingSentry();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_ParkingSentry_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_SENTRY;
    string strKeyId = KEY_PARKING_SENTRY;
    string strChgType;
    vecParkingSentryList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuParkingSentryTab stuTableInfo;
        stuTableInfo.community_id = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.sentry_id    = atol(tableData[i]["sentry_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] sentry_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.sentry_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgParkingSentry *sendMsg = new MsgParkingSentry();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 设备数据采集明细属性 equipment_dt_template_detail_attr
int MsgDealer::Do_EquipTemplateAttr_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_TEMPLATE_ATTR;
    string strKeyId = KEY_EQUIP_TEMPLATE_ATTR;
    string strChgType;
    vecEquipmentDtTemplateDetailAttrList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"organ_id",     //
			"community_id", //
			"dt_template_detail_attr_id",   //
			"dt_template_detail_id",        //
			"equipment_inst_id",    //
			"equipment_attr_id",    //
			"equipment_attr_desc",  //
			"default_val",  //
			"is_select",    //
			"weight",       //
			"valid_type",   //
			"valid_val",    //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipmentDtTemplateDetailAttrTab stuTableInfo;
        stuTableInfo.organ_id                   = atol(tableData[i]["organ_id"].c_str());
        stuTableInfo.community_id               = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.dt_template_detail_attr_id = atol(tableData[i]["dt_template_detail_attr_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] dt_template_detail_attr_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.dt_template_detail_attr_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.dt_template_detail_id = atol(tableData[i]["dt_template_detail_id"].c_str());
        stuTableInfo.equipment_inst_id     = atol(tableData[i]["equipment_inst_id"].c_str());
        stuTableInfo.equipment_attr_id     = atol(tableData[i]["equipment_attr_id"].c_str());
        stuTableInfo.equipment_attr_desc   = tableData[i]["equipment_attr_desc"].c_str();
        stuTableInfo.default_val           = tableData[i]["default_val"].c_str();
        stuTableInfo.is_select             = atoi(tableData[i]["is_select"].c_str());
        stuTableInfo.weight                = atof(tableData[i]["weight"].c_str());
        stuTableInfo.valid_type            = tableData[i]["valid_type"].c_str();
        stuTableInfo.valid_val             = tableData[i]["valid_val"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgEquipTemplateAttr *sendMsg = new MsgEquipTemplateAttr();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_EquipTemplateAttr_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_TEMPLATE_ATTR;
    string strKeyId = KEY_EQUIP_TEMPLATE_ATTR;
    string strChgType;
    vecEquipmentDtTemplateDetailAttrList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipmentDtTemplateDetailAttrTab stuTableInfo;
        stuTableInfo.organ_id                   = atol(tableData[i]["organ_id"].c_str());
        stuTableInfo.community_id               = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.dt_template_detail_attr_id = atol(tableData[i]["dt_template_detail_attr_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] dt_template_detail_attr_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.dt_template_detail_attr_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_id = atol(tableData[i]["equipment_inst_id"].c_str());
        stuTableInfo.equipment_attr_id = atol(tableData[i]["equipment_attr_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgEquipTemplateAttr *sendMsg = new MsgEquipTemplateAttr();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 设备阀值明细采集属性 equipment_threshold_attr
int MsgDealer::Do_EquipThresholdAttr_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_THRESHOLD_ATTR;
    string strKeyId = KEY_EQUIP_THRESHOLD_ATTR;
    string strChgType;
    vecEquipmentThresHoldAttrList vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"organ_id",     //
			"community_id", //
			"thresholdl_attr_id",   //
			"equipment_inst_id",    //
			"equipment_attr_id",    //
			"valid_type",   //
			"valid_val",    //
			"weight",       //
			"status",       //
			"alarm_type",   //
			"con_time",     //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipmentThresHoldAttrTab stuTableInfo;
        stuTableInfo.organ_id          = atol(tableData[i]["organ_id"].c_str());
        stuTableInfo.community_id      = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.thresholdl_attr_id = atol(tableData[i]["thresholdl_attr_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] thresholdl_attr_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.thresholdl_attr_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_id = atol(tableData[i]["equipment_inst_id"].c_str());
        stuTableInfo.equipment_attr_id = atol(tableData[i]["equipment_attr_id"].c_str());
        stuTableInfo.valid_type        = tableData[i]["valid_type"].c_str();
        stuTableInfo.valid_val         = tableData[i]["valid_val"].c_str();
        stuTableInfo.weight            = atof(tableData[i]["weight"].c_str());
        stuTableInfo.status            = atoi(tableData[i]["status"].c_str());
        stuTableInfo.alarm_type        = atoi(tableData[i]["alarm_type"].c_str());
        stuTableInfo.con_time          = atoi(tableData[i]["con_time"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgEquipThresholdAttr *sendMsg = new MsgEquipThresholdAttr();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_EquipThresholdAttr_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIP_THRESHOLD_ATTR;
    string strKeyId = KEY_EQUIP_THRESHOLD_ATTR;
    string strChgType;
    vecEquipmentThresHoldAttrList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipmentThresHoldAttrTab stuTableInfo;
        stuTableInfo.organ_id            = atol(tableData[i]["organ_id"].c_str());
        stuTableInfo.community_id        = atol(tableData[i]["community_id"].c_str());
        stuTableInfo.thresholdl_attr_id  = atol(tableData[i]["thresholdl_attr_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] thresholdl_attr_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.thresholdl_attr_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        stuTableInfo.equipment_inst_id = atol(tableData[i]["equipment_inst_id"].c_str());
        stuTableInfo.equipment_attr_id = atol(tableData[i]["equipment_attr_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgEquipThresholdAttr *sendMsg = new MsgEquipThresholdAttr();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 业主停车卡关系: parking_card_type_parking_rel
int MsgDealer::Do_CardTypeParkingRel_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_CARD_TYPE_PARKING_REL;
    string strKeyId = KEY_CARD_TYPE_PARKING_REL;
    string strChgType;
    vecCardTypeParkingRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"id",   //
			"card_type_id", //
			"place_id",     //
			"parking_id",   //
			"create_date",  //
			"status",       //
			"update_date",  //
			"community_id", //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuCardTypeParkingRelTab stuTableInfo;

        stuTableInfo.rel_id          = atol(tableData[i]["id"].c_str());
        stuTableInfo.card_type_id    = atol(tableData[i]["card_type_id"].c_str());
        stuTableInfo.place_id        = atol(tableData[i]["place_id"].c_str());
        stuTableInfo.parking_id      = atol(tableData[i]["parking_id"].c_str());
        stuTableInfo.create_date     = tableData[i]["create_date"].c_str();
        stuTableInfo.status          = atoi(tableData[i]["status"].c_str());
        stuTableInfo.update_date     = tableData[i]["update_date"].c_str();
		stuTableInfo.community_id    = atol(tableData[i]["community_id"].c_str());
        
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        LOG_DEBUG("vTableList is empty, just return ok...");
        return SYS_MC_DATA_DROPED;
    }

    MsgCardTypeParkingRel *sendMsg = new MsgCardTypeParkingRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_CardTypeParkingRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PARKING_CARD_REL;
    string strKeyId = KEY_CARD_TYPE_PARKING_REL;
    string strChgType;
    vecCardTypeParkingRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuCardTypeParkingRelTab stuTableInfo;
        stuTableInfo.rel_id          = atol(tableData[i]["id"].c_str());
        stuTableInfo.community_id    = atol(tableData[i]["community_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    if (vTableList.size() == 0)
    {
        return SYS_MC_DATA_DROPED;
    }

    MsgCardTypeParkingRel *sendMsg = new MsgCardTypeParkingRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    
    return iRet;
}

// 楼层表: tb_uhome_floor
int MsgDealer::Do_TBUhomeFloor_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_FLOOR;
    string strKeyId = KEY_FLOOR;
    string strChgType;
    vecStuTbUhomeFloorList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"floor_id",     //
			"floor_code",   //
			"floor_name",   //
			"build_id",     //
			"unit_id",      //
			"floor_status", //
			"e_floor_id",   //
			"floor_index",  //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeFloorTab stuTableInfo;

        stuTableInfo.community_id   = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            //LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        
        stuTableInfo.floor_id       = atol(tableData[i]["floor_id"].c_str());	    
	    stuTableInfo.floor_code     = tableData[i]["floor_code"].c_str();
	    stuTableInfo.floor_name     = tableData[i]["floor_name"].c_str();
	    stuTableInfo.build_id       = atol(tableData[i]["build_id"].c_str());
        stuTableInfo.unit_id        = atol(tableData[i]["unit_id"].c_str());
	    stuTableInfo.status         = atoi(tableData[i]["floor_status"].c_str()); 
        stuTableInfo.thirdFloorId   = tableData[i]["e_floor_id"].c_str();
        stuTableInfo.floor_index    = atoi(tableData[i]["floor_index"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    // 组装信息
    MsgTbUhomeFloor *sendMsg = new MsgTbUhomeFloor();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_TBUhomeFloor_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_FLOOR;
    string strKeyId = KEY_FLOOR;
    string strChgType;
    vecStuTbUhomeFloorList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeFloorTab stuTableInfo;

        stuTableInfo.community_id   = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            //LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vOrganIdList.getReaderData().size());
            continue;
        }

        stuTableInfo.floor_id       = atol(tableData[i]["floor_id"].c_str());
        stuTableInfo.thirdFloorId   = tableData[i]["e_floor_id"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    // 组装信息
    MsgTbUhomeFloor *sendMsg = new MsgTbUhomeFloor();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    
    LOG_DEBUG("LEAVE");    
    return iRet;
}

// 租赁逻辑资源表: res_lease
int MsgDealer::Do_ResLease_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_RES_LEASE;
    string strKeyId = KEY_RES_LEASE;
    string strChgType;
    vecStuResLeaseList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"res_id",       //
			"res_code",     //
			"res_file_code",        //
			"res_name",     //
			"res_type",     //
			"res_style",    //
			"build_area",   //
			"used_area",    //
			"bill_area",    //
			"bill_mode",    //
			"lease_mode",   //
			"res_purpose",  //
			"busi_status",  //
			"res_status",   //
			"lease_status", //
			"one_apartment_id",     //
			"one_hall",     //
			"one_room",     //
			"one_toilet",   //
			"one_direction",        //
			"one_build_id", //
			"one_unit_id",  //
			"one_floor_id", //
			"management_type",//
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuResLeaseTab stuTableInfo;

        stuTableInfo.community_id   = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            //LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        
        stuTableInfo.res_id         = atol(tableData[i]["res_id"].c_str());
	    stuTableInfo.res_code       = tableData[i]["res_code"].c_str();
	    stuTableInfo.res_file_code  = tableData[i]["res_file_code"].c_str();
	    stuTableInfo.res_name       = tableData[i]["res_name"].c_str();
	    stuTableInfo.res_type       = atoi(tableData[i]["res_type"].c_str());
        stuTableInfo.res_style      = atoi(tableData[i]["res_style"].c_str());
        stuTableInfo.build_area     = tableData[i]["build_area"].c_str();
        stuTableInfo.used_area      = tableData[i]["used_area"].c_str();
        stuTableInfo.bill_area      = tableData[i]["bill_area"].c_str();
        stuTableInfo.bill_mode      = atoi(tableData[i]["bill_mode"].c_str());
        stuTableInfo.lease_mode     = atoi(tableData[i]["lease_mode"].c_str());
        stuTableInfo.res_purpose    = atoi(tableData[i]["res_purpose"].c_str());
        stuTableInfo.busi_status    = atoi(tableData[i]["busi_status"].c_str());
        stuTableInfo.res_status     = atoi(tableData[i]["res_status"].c_str());
        stuTableInfo.lease_status   = atoi(tableData[i]["lease_status"].c_str());
        stuTableInfo.apartment_id   = atol(tableData[i]["one_apartment_id"].c_str());
        stuTableInfo.hall           = atoi(tableData[i]["one_hall"].c_str());
        stuTableInfo.room           = atoi(tableData[i]["one_room"].c_str());
        stuTableInfo.toilet         = atoi(tableData[i]["one_toilet"].c_str());
        stuTableInfo.direction      = atoi(tableData[i]["one_direction"].c_str());
        stuTableInfo.build_id       = atol(tableData[i]["one_build_id"].c_str());
        stuTableInfo.unit_id        = atol(tableData[i]["one_unit_id"].c_str());
        stuTableInfo.floor_id       = atol(tableData[i]["one_floor_id"].c_str());
        stuTableInfo.management_type= atoi(tableData[i]["management_type"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);      
    }

    // 组装信息
    MsgResLease *sendMsg = new MsgResLease();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}
int MsgDealer::Do_ResLease_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_RES_LEASE;
    string strKeyId = KEY_RES_LEASE;
    string strChgType;
    vecStuResLeaseList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuResLeaseTab stuTableInfo;

        stuTableInfo.community_id   = atol(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            //LOG_DEBUG("organ_id[%d] list_size[%d] dont't need deal, continue", stuTableInfo.community_id, g_vOrganIdList.getReaderData().size());
            continue;
        }
        
        stuTableInfo.res_id       = atol(tableData[i]["res_id"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet);
    }

    // 组装信息
    MsgResLease *sendMsg = new MsgResLease();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg); 
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    
    LOG_DEBUG("LEAVE");    
    return iRet;
}

// 60-账目信息
int MsgDealer::Do_AcctItemType_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_ACCT_ITEM_TYPE;
    string strKeyId = KEY_ACCT_ITEM_TYPE;
    string strChgType;
    vecAcctItemTypeList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"organ_id",     //
			"acct_item_type_id",    //
			"acct_item_type_name",  //
			"acct_item_type_code",  //
			"status",       //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuAcctItemTypeTab stuTableInfo;

        long organId = atol(tableData[i]["organ_id"].c_str());

        if(organId != 1) // organ_id不等于1则不处理
        {
            LOG_INFO("organ_id ne 1,organ_id[%ld]", organId);
            continue;
        }
        
        stuTableInfo.AcctItemTypeId     = atol(tableData[i]["acct_item_type_id"].c_str());
        stuTableInfo.AcctItemTypeName   = tableData[i]["acct_item_type_name"].c_str();
        stuTableInfo.AcctItemTypeCode   = tableData[i]["acct_item_type_code"].c_str();
        stuTableInfo.status             = atoi(tableData[i]["status"].c_str());

        vTableList.push_back(stuTableInfo);
        
    }

    // 组装信息
    MsgAcctItemType *sendMsg = new MsgAcctItemType();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_AcctItemType_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_ACCT_ITEM_TYPE;
    string strKeyId = KEY_ACCT_ITEM_TYPE;
    string strChgType;
    vecAcctItemTypeList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuAcctItemTypeTab stuTableInfo;

        long organId = atol(tableData[i]["organ_id"].c_str());

        if(organId != 1) // organ_id不等于1则不处理
        {
            continue;
        }
        
        stuTableInfo.AcctItemTypeId = atol(tableData[i]["acct_item_type_id"].c_str());

        vTableList.push_back(stuTableInfo);
    }

    // 组装信息
    MsgAcctItemType *sendMsg = new MsgAcctItemType();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg); 
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    
    LOG_DEBUG("LEAVE");    
    return iRet;
}

// 61-费用科目组信息
int MsgDealer::Do_FeeGroupType_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_FEE_GROUP_TYPE;
    string strKeyId = KEY_FEE_GROUP_TYPE;
    string strChgType;
    vecFeeGroupTypeList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"organ_id",     //
			"fee_group_type_id",    //
			"fee_group_type_name",  //
			"group_code",   //
			"status",       //
			"crt_date",     //
			"update_date",  //
			"multi_biz",    //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuFeeGroupTypeTab stuTableInfo;

        stuTableInfo.organId = atol(tableData[i]["organ_id"].c_str());

        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organId))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organId, g_vOrganIdList.getReaderData().size());
            continue;
        }

        stuTableInfo.feeGroupTypeId   = atol(tableData[i]["fee_group_type_id"].c_str());
        stuTableInfo.feeGroupTypeName = tableData[i]["fee_group_type_name"].c_str();
        stuTableInfo.groupCode        = tableData[i]["group_code"].c_str();
        stuTableInfo.status           = atoi(tableData[i]["status"].c_str());
        stuTableInfo.createTime       = tableData[i]["crt_date"].c_str();
        stuTableInfo.updateTime       = tableData[i]["update_date"].c_str();
        stuTableInfo.multiBiz         = atoi(tableData[i]["multi_biz"].c_str());
        

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organId,0,syscodeSet);      
    }

    // 组装信息
    MsgFeeGroupType *sendMsg = new MsgFeeGroupType();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_FeeGroupType_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_FEE_GROUP_TYPE;
    string strKeyId = KEY_FEE_GROUP_TYPE;
    string strChgType;
    vecFeeGroupTypeList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuFeeGroupTypeTab stuTableInfo;

        stuTableInfo.organId = atol(tableData[i]["organ_id"].c_str());

        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organId))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organId, g_vOrganIdList.getReaderData().size());
            continue;
        }

        stuTableInfo.feeGroupTypeId = atol(tableData[i]["fee_group_type_id"].c_str());
        
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organId,0,syscodeSet); 
    }

    // 组装信息
    MsgFeeGroupType *sendMsg = new MsgFeeGroupType();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg); 
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    
    LOG_DEBUG("LEAVE");    
    return iRet;
}

// 62-费用科目
int MsgDealer::Do_FeeItemType_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_FEE_ITEM_TYPE;
    string strKeyId = KEY_FEE_ITEM_TYPE;
    string strChgType;
    vecFeeItemTypeList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"organ_id",     //
			"fee_item_type_id",     //
			"group_id",     //
			"fee_item_type_name",   //
			"fee_item_type_code",   //
			"english_name", //
			"stuts",        //
			"crt_date",     //
			"tax_rate",     //
			"rate_day",     //
			"rate_month",   //
			"exempt_days",  //
			"lfee_rate",    //
			"ltax_rate",    //
			"lfee_mode",    //
			"lfee_day_type",        //
			"lfee_ref_type",        //
			"lfee_precision",       //
			"lfee_mod_method",      //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuFeeItemTypeTab stuTableInfo;

        stuTableInfo.organId = atol(tableData[i]["organ_id"].c_str());

        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organId))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organId, g_vOrganIdList.getReaderData().size());
            continue;
        }

        stuTableInfo.feeItemTypeId    = atol(tableData[i]["fee_item_type_id"].c_str());
        stuTableInfo.groupId          = atol(tableData[i]["group_id"].c_str());
        stuTableInfo.feeItemTypeName  = tableData[i]["fee_item_type_name"].c_str();
        stuTableInfo.feeItemTypeCode  = tableData[i]["fee_item_type_code"].c_str();
        stuTableInfo.englishName      = tableData[i]["english_name"].c_str();
        stuTableInfo.status           = atoi(tableData[i]["stuts"].c_str());
        stuTableInfo.createTime       = tableData[i]["crt_date"].c_str();
        stuTableInfo.taxRate          = atof(tableData[i]["tax_rate"].c_str());
        stuTableInfo.rateDay          = atoi(tableData[i]["rate_day"].c_str());
        stuTableInfo.rateMonth        = atoi(tableData[i]["rate_month"].c_str());
        stuTableInfo.exemptDays       = atoi(tableData[i]["exempt_days"].c_str());
        stuTableInfo.lfeeRate         = atof(tableData[i]["lfee_rate"].c_str());
        stuTableInfo.ltaxRate         = atof(tableData[i]["ltax_rate"].c_str());
        stuTableInfo.lfeeMode         = atoi(tableData[i]["lfee_mode"].c_str());
        stuTableInfo.lfeeDayType      = atoi(tableData[i]["lfee_day_type"].c_str());
        stuTableInfo.lfeeRefType      = atoi(tableData[i]["lfee_ref_type"].c_str());
        stuTableInfo.lfeePrecision    = atoi(tableData[i]["lfee_precision"].c_str());
        stuTableInfo.lfeeModMethod    = atoi(tableData[i]["lfee_mod_method"].c_str());

        vTableList.push_back(stuTableInfo);        

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organId,0,syscodeSet); 
    }

    // 组装信息
    MsgFeeItemType *sendMsg = new MsgFeeItemType();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;   
}

int MsgDealer::Do_FeeItemType_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_FEE_ITEM_TYPE;
    string strKeyId = KEY_FEE_ITEM_TYPE;
    string strChgType;
    vecFeeItemTypeList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuFeeItemTypeTab stuTableInfo;

        stuTableInfo.organId = atol(tableData[i]["organ_id"].c_str());

        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organId))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organId, g_vOrganIdList.getReaderData().size());
            continue;
        }

        stuTableInfo.feeItemTypeId    = atol(tableData[i]["fee_item_type_id"].c_str());
        stuTableInfo.groupId          = atol(tableData[i]["group_id"].c_str());

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organId,0,syscodeSet); 
    }

    // 组装信息
    MsgFeeItemType *sendMsg = new MsgFeeItemType();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg); 
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    
    LOG_DEBUG("LEAVE");    
    return iRet;   
}

// 63-账目类型与费用科目
int MsgDealer::Do_BillAcctFeeItem_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_BILL_ACCT_FEE_ITEM;
    string strKeyId = KEY_BILL_ACCT_FEE_ITEM;
    string strChgType;
    vecBillAcctFeeItemList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"seq_id",       //
			"acct_item_type_id",    //
			"fee_item_group_id",    //
			"status",       //
			"create_date",  //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillAcctFeeItemTab stuTableInfo;

        stuTableInfo.seqId           = atol(tableData[i]["seq_id"].c_str());
        stuTableInfo.AcctItemTypeId  = atol(tableData[i]["acct_item_type_id"].c_str());
        stuTableInfo.feeGroupTypeId  = atol(tableData[i]["fee_item_group_id"].c_str());
        stuTableInfo.status          = atoi(tableData[i]["status"].c_str());
        stuTableInfo.createTime      = tableData[i]["create_date"].c_str();

        vTableList.push_back(stuTableInfo);        
    }

    // 组装信息
    MsgBillAcctFeeItem *sendMsg = new MsgBillAcctFeeItem();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;   
}

int MsgDealer::Do_BillAcctFeeItem_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_BILL_ACCT_FEE_ITEM;
    string strKeyId = KEY_BILL_ACCT_FEE_ITEM;
    string strChgType;
    vecBillAcctFeeItemList  vTableList;
	std::set<std::string> syscodeSet;

    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillAcctFeeItemTab stuTableInfo;

        stuTableInfo.seqId           = atol(tableData[i]["seq_id"].c_str());
        stuTableInfo.AcctItemTypeId  = atol(tableData[i]["acct_item_type_id"].c_str());
        stuTableInfo.feeGroupTypeId  = atol(tableData[i]["fee_item_group_id"].c_str());

        
        vTableList.push_back(stuTableInfo);
    }

    // 组装信息
    MsgBillAcctFeeItem *sendMsg = new MsgBillAcctFeeItem();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg); 
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    
    LOG_DEBUG("LEAVE");    
    return iRet;    
}

int MsgDealer::Do_Region_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_REGION;
    string strKeyId = KEY_REGION;
    string strChgType;
    vecTbUhomeRegionList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"region_id",    //
			"level",        //
			"name", //
			"py_sname",     //
			"code", //
			"remark",       //
			"parent_region_id",     //
			"alias",        //
			"status",       //
			"create_time",  //
			"update_time",  //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeRegionTab stuTableInfo;

        stuTableInfo.regionId           = atoi(tableData[i]["region_id"].c_str());
        stuTableInfo.level              = atoi(tableData[i]["level"].c_str());
        stuTableInfo.name               = tableData[i]["name"].c_str();
        stuTableInfo.pyName             = tableData[i]["py_sname"].c_str();
        stuTableInfo.code               = tableData[i]["code"].c_str();       
        stuTableInfo.remark             = tableData[i]["remark"].c_str();
        stuTableInfo.parentRegionId     = atoi(tableData[i]["parent_region_id"].c_str());
        stuTableInfo.alias              = tableData[i]["alias"].c_str();
        stuTableInfo.status             = atoi(tableData[i]["status"].c_str());
        stuTableInfo.createTime         = tableData[i]["create_time"].c_str();
        stuTableInfo.updateTime         = tableData[i]["update_time"].c_str();

        vTableList.push_back(stuTableInfo);        
    }

    // 组装信息
    MsgTbUhomeRegion *sendMsg = new MsgTbUhomeRegion();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;    
}


int MsgDealer::Do_Region_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_REGION;
    string strKeyId = KEY_REGION;
    string strChgType;
    vecTbUhomeRegionList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuTbUhomeRegionTab stuTableInfo;

        stuTableInfo.regionId           = atoi(tableData[i]["region_id"].c_str());
		stuTableInfo.updateTime         = tableData[i]["update_time"].c_str();
        
        vTableList.push_back(stuTableInfo);
    }

    // 组装信息
    MsgTbUhomeRegion *sendMsg = new MsgTbUhomeRegion();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg); 
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    
    LOG_DEBUG("LEAVE");    
    return iRet; 
}

// 65-黑白名单
int MsgDealer::Do_Person_Black_White_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PERSON_BLACK_WHITE;
    string strKeyId = KEY_PERSON_BLACK_WHITE;
    string strChgType;
    vecPersonBlackWhiteList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"status",       //
			"id",   //
			"person_name",  //
			"person_type",  //
			"obj_id",       //
			"type", //
			"certi_type",   //
			"certi_nbr",    //
			"cust_phone",   //
			"car_no",       //
			"head_pic",     //
			"eff_time",     //
			"exp_time",     //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuPersonBlackWhiteTab stuTableInfo;

        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_INFO("community_id=[%ld] id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.id, g_vCommIdList.getReaderData().size());
            continue;
        }
        
        stuTableInfo.status         = atoi(tableData[i]["status"].c_str());
        stuTableInfo.id             = atoi(tableData[i]["id"].c_str());
        stuTableInfo.person_name    = tableData[i]["person_name"].c_str();
        stuTableInfo.person_type    = atoi(tableData[i]["person_type"].c_str());
        stuTableInfo.obj_id         = atoi(tableData[i]["obj_id"].c_str());       
        stuTableInfo.type           = atoi(tableData[i]["type"].c_str());
        stuTableInfo.certi_type     = atoi(tableData[i]["certi_type"].c_str());
        stuTableInfo.certi_nbr      = tableData[i]["certi_nbr"].c_str();
        stuTableInfo.cust_phone     = tableData[i]["cust_phone"].c_str();
        stuTableInfo.car_no         = tableData[i]["car_no"].c_str();
        stuTableInfo.head_pic       = tableData[i]["head_pic"].c_str();
        stuTableInfo.eff_time       = tableData[i]["eff_time"].c_str();
        stuTableInfo.exp_time       = tableData[i]["exp_time"].c_str();

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    // 组装信息
    MsgPersonBlackWhite *sendMsg = new MsgPersonBlackWhite();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;    
}
int MsgDealer::Do_Person_Black_White_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PERSON_BLACK_WHITE;
    string strKeyId = KEY_PERSON_BLACK_WHITE;
    string strChgType;
    vecPersonBlackWhiteList  vTableList;
	std::set<std::string> syscodeSet;

    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuPersonBlackWhiteTab stuTableInfo;
        
        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, stuTableInfo.id, g_vCommIdList.getReaderData().size());
            continue;
        }
        
        stuTableInfo.status         = atoi(tableData[i]["status"].c_str());        
        stuTableInfo.id             = atoi(tableData[i]["id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    MsgPersonBlackWhite *sendMsg = new MsgPersonBlackWhite();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 66-土地
int MsgDealer::Do_Blank_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_BLANK;
    string strKeyId = KEY_BLANK;
    string strChgType;
    vecBlankList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
	"community_id", //
	"blank_id",     //土地Id
	"e_blank_id",   //第三方土地Id
	"blank_code",   //土地编码
	"blank_name",   //土地名称
	"province",     //所在省
	"city", //所在市
	"region",       //所在区
	"address",      //土地地址
	"build_area",   //土地面积
	"blank_status", //土地状态
	"resland_type", //资源土地分类
	"land_price",   //交地价
	"the_no",       //土地宗地号
	"approval_date",        //批准日期
	"service_life", //使用年限
	"landuse_type", //用途分类
	"landuse",      //土地用途
	"mode_oper",    //经营方式
	"acreage",      //计容面积
	"land_rate",    //容积率
	"is_certificate",       //是否拥有土地证
	"start_date",   //开始日期
	"end_date",     //终止日期
	"redline_area", //红线面积
	"lease_status", //0:不可租 1:可租
	};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBlankTab stuTableInfo;

        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }

		stuTableInfo.blank_id			= atoi(tableData[i]["blank_id"].c_str());	//土地Id
		stuTableInfo.third_blank_id		= tableData[i]["e_blank_id"].c_str(); 		//第三方土地Id
		stuTableInfo.blank_code			= tableData[i]["blank_code"].c_str(); 		//土地编码
		stuTableInfo.blank_name			= tableData[i]["blank_name"].c_str(); 		//土地名称
		stuTableInfo.province			= atoi(tableData[i]["province"].c_str());	//所在省
		stuTableInfo.city				= atoi(tableData[i]["city"].c_str());		//所在市
		stuTableInfo.region				= atoi(tableData[i]["region"].c_str());		//所在区
		stuTableInfo.address			= tableData[i]["address"].c_str();			//土地地址
		stuTableInfo.build_area			= tableData[i]["build_area"].c_str();		//土地面积
		stuTableInfo.blank_status		= atoi(tableData[i]["blank_status"].c_str());//土地状态
		stuTableInfo.resland_type		= atoi(tableData[i]["resland_type"].c_str());//资源土地分类
		stuTableInfo.land_price			= tableData[i]["land_price"].c_str();			//交地价
		stuTableInfo.the_no				= tableData[i]["the_no"].c_str(); 				//土地宗地号
		stuTableInfo.approval_date		= atoi(tableData[i]["approval_date"].c_str());	//批准日期
		stuTableInfo.service_life		= tableData[i]["service_life"].c_str();			//使用年限
		stuTableInfo.landuse_type		= atoi(tableData[i]["landuse_type"].c_str());	//用途分类
		stuTableInfo.landuse			= atoi(tableData[i]["landuse"].c_str());		//土地用途
		stuTableInfo.mode_oper			= atoi(tableData[i]["mode_oper"].c_str());		//经营方式
		stuTableInfo.acreage			= tableData[i]["acreage"].c_str();				//计容面积
		stuTableInfo.land_rate			= tableData[i]["land_rate"].c_str();			//容积率
		stuTableInfo.is_certificate		= atoi(tableData[i]["is_certificate"].c_str()); //是否拥有土地证
		stuTableInfo.start_date			= atoi(tableData[i]["start_date"].c_str()); 	//开始日期
		stuTableInfo.end_date			= atoi(tableData[i]["end_date"].c_str());		//终止日期
		stuTableInfo.redline_area		= tableData[i]["redline_area"].c_str();			//红线面积
		stuTableInfo.lease_status		= atoi(tableData[i]["lease_status"].c_str());	//0:不可租 1:可租

        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    // 组装信息
    MsgBlank *sendMsg = new MsgBlank();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_Blank_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_BLANK;
    string strKeyId = KEY_BLANK;
    string strChgType;
    vecBlankList  vTableList;
	std::set<std::string> syscodeSet;

    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBlankTab stuTableInfo;
        
        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
              
        stuTableInfo.blank_id             = atoi(tableData[i]["blank_id"].c_str());
		stuTableInfo.third_blank_id		  = tableData[i]["e_blank_id"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    MsgBlank *sendMsg = new MsgBlank();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 67-公共区域
int MsgDealer::Do_PubArea_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PUBAREA;
    string strKeyId = KEY_PUBAREA;
    string strChgType;
    vecPubAreaList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
	"community_id", //
	"pubarea_id",   //公共区域Id
	"e_pubarea_id", //第三方公共区域Id
	"pubarea_code", //公共区域编码
	"pubarea_name", //公共区域名称
	"pubarea_type", //公共区域类型
	"pub_area",     //公共区域面积
	"pubarea_status",       //状态
	};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuPubAreaTab stuTableInfo;

        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
		
		stuTableInfo.pubarea_id			= atoi(tableData[i]["pubarea_id"].c_str());		//公共区域Id
		stuTableInfo.third_pubarea_id	= tableData[i]["e_pubarea_id"].c_str();			//第三方公共区域Id
		stuTableInfo.pubarea_code		= tableData[i]["pubarea_code"].c_str();			//公共区域编码
		stuTableInfo.pubarea_name		= tableData[i]["pubarea_name"].c_str();			//公共区域名称
		stuTableInfo.pubarea_type		= atoi(tableData[i]["pubarea_type"].c_str());	//公共区域类型
		stuTableInfo.pub_area			= tableData[i]["pub_area"].c_str();				//公共区域面积
		stuTableInfo.pubarea_status		= atoi(tableData[i]["pubarea_status"].c_str());	//状态
	
        vTableList.push_back(stuTableInfo); 

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    // 组装信息
    MsgPubArea *sendMsg = new MsgPubArea();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_PubArea_Del(const string& strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_PUBAREA;
    string strKeyId = KEY_PUBAREA;
    string strChgType;
    vecPubAreaList  vTableList;
	std::set<std::string> syscodeSet;

    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuPubAreaTab stuTableInfo;
        
        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
             
        stuTableInfo.pubarea_id             = atoi(tableData[i]["pubarea_id"].c_str());
		stuTableInfo.third_pubarea_id		= tableData[i]["e_pubarea_id"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    MsgPubArea *sendMsg = new MsgPubArea();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;
}

// 68-场地
int MsgDealer::Do_Field_Add_Upd(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_FIELD;
    string strKeyId = KEY_FIELD;
    string strChgType;
    vecFieldList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"field_id",     //场地Id
			"e_field_id",   //第三方场地Id
			"field_code",   //场地CODE
			"field_name",   //场地名称
			"field_area",   //占地面积
			"field_type",   //场地类型名称
			"working_desc", //营业时间描述
			"field_desc",   //场地备注
			"field_state",  //场地状态
			"lease_status", //0:不可租 1:可租
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuFieldTab stuTableInfo;

        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }

		stuTableInfo.field_id			= atoi(tableData[i]["field_id"].c_str());		//场地Id
		stuTableInfo.third_field_id 	= tableData[i]["e_field_id"].c_str();			//第三方场地Id
		stuTableInfo.field_code			= tableData[i]["field_code"].c_str();			//场地CODE
		stuTableInfo.field_name			= tableData[i]["field_name"].c_str();			//场地名称
		stuTableInfo.field_area			= atof(tableData[i]["field_area"].c_str());		//占地面积
		stuTableInfo.field_type			= atoi(tableData[i]["field_type"].c_str());		//场地类型名称
		stuTableInfo.working_desc		= tableData[i]["working_desc"].c_str();			//营业时间描述
		stuTableInfo.field_desc			= tableData[i]["field_desc"].c_str();			//场地备注
		stuTableInfo.field_state		= atoi(tableData[i]["field_state"].c_str());	//场地状态
		stuTableInfo.lease_status		= atoi(tableData[i]["lease_status"].c_str());	//0:不可租 1:可租
	
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    // 组装信息
    MsgField *sendMsg = new MsgField();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_Field_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_FIELD;
    string strKeyId = KEY_FIELD;
    string strChgType;
    vecFieldList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuFieldTab stuTableInfo;
        
        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
             
        stuTableInfo.field_id             = atoi(tableData[i]["field_id"].c_str());
		stuTableInfo.third_field_id		  = tableData[i]["e_field_id"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    MsgField *sendMsg = new MsgField();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
    return iRet;	
}

// 69-广告位
int MsgDealer::Do_Billboard_Add_Upd(const string& strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_BILLBOARD;
    string strKeyId = KEY_BILLBOARD;
    string strChgType;
    vecBillboardList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"billboard_id", //广告位Id
			"e_billboard_id",       //第三方广告位Id
			"billboard_code",       //广告位CODE
			"billboard_name",       //广告位名称
			"billboard_type",       //广告位类型名称
			"billboard_nature",     //广告位性质
			"billboard_spec",       //规格尺寸
			"billboard_state",      //广告位状态
			"develop_type", //招商类别
			"billboard_desc",       //广告位备注
			"lease_status", //0:不可租 1:可租
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillboardTab stuTableInfo;

        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }

		stuTableInfo.billboard_id		= atoi(tableData[i]["billboard_id"].c_str());	//广告位Id
		stuTableInfo.third_billboard_id	= tableData[i]["e_billboard_id"].c_str();		//第三方广告位Id
		stuTableInfo.billboard_code		= tableData[i]["billboard_code"].c_str();		//广告位CODE
		stuTableInfo.billboard_name		= tableData[i]["billboard_name"].c_str();		//广告位名称
		stuTableInfo.billboard_type		= atoi(tableData[i]["billboard_type"].c_str());	//广告位类型名称
		stuTableInfo.billboard_nature	= atoi(tableData[i]["billboard_nature"].c_str());//广告位性质
		stuTableInfo.billboard_spec		= tableData[i]["billboard_spec"].c_str();			//规格尺寸
		stuTableInfo.billboard_state	= atoi(tableData[i]["billboard_state"].c_str());	//广告位状态
		stuTableInfo.develop_type		= tableData[i]["develop_type"].c_str();				//招商类别
		stuTableInfo.billboard_desc		= tableData[i]["billboard_desc"].c_str();			//广告位备注
		stuTableInfo.lease_status		= atoi(tableData[i]["lease_status"].c_str());		//0:不可租 1:可租
		
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    // 组装信息
    MsgBillboard *sendMsg = new MsgBillboard();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_Billboard_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_BILLBOARD;
    string strKeyId = KEY_BILLBOARD;
    string strChgType;
    vecBillboardList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuBillboardTab stuTableInfo;
        
        stuTableInfo.community_id   = atoi(tableData[i]["community_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByCommunityId(stuTableInfo.community_id))
        {
            LOG_DEBUG("community_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.community_id, g_vCommIdList.getReaderData().size());
            continue;
        }
               
        stuTableInfo.billboard_id             = atoi(tableData[i]["billboard_id"].c_str());
		stuTableInfo.third_billboard_id		  = tableData[i]["e_billboard_id"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,stuTableInfo.community_id,syscodeSet); 
    }

    MsgBillboard *sendMsg = new MsgBillboard();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
	return iRet;
}

// mg70-员工授权
int MsgDealer::Do_Door_AdminUser_Access_Add_Upd(const string &strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
	string strDataArea = DATA_AREA_DOOR_ADMINUSER_ACCESS;
	string strKeyId = KEY_DOOR_ADMINUSER_ACCESS;
	string strChgType;
	vecDoorAdminUserAccessTabList  vTableList;
	std::set<std::string> syscodeSet;
	
	RowChange rowChgBody;
	rowChgBody.ParseFromString(strMsg);

	if (protocol::INSERT == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_ADD;
	}
	else if (protocol::UPDATE == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_UPD;
	}
	else
	{
		return SYS_MC_DATA_DROPED;
	}

	// 解析表数据
	TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"access_id",    //授权标识
			"door_id",      //门禁标识
			"user_id",      //员工标识
			"organ_id",     //组织机构ID
			"community_id", //所属项目
			"status",       //状态  1：正在使用 2：禁用 -1：删除
			"start_time",   //生效时间，格式 yy-mm-dd hh:MM-ss
			"end_time",     //
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

	for (unsigned int i=0; i<tableData.size(); ++i)
	{
		stDoorAdminUserAccessTab stuTableInfo;

		long organId   = atoi(tableData[i]["community_id"].c_str());
		if (!SubscribeAuth::getInstance()->authByCommunityId(organId))
		{
			LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", organId, g_vCommIdList.getReaderData().size());
			continue;
		}

		stuTableInfo.accessId = tableData[i]["access_id"];			//授权标识
		stuTableInfo.doorId = tableData[i]["door_id"];				//门禁标识
		stuTableInfo.userId = tableData[i]["user_id"];				//员工标识
		stuTableInfo.organId = tableData[i]["organ_id"];			//组织机构ID
		stuTableInfo.communityId = tableData[i]["community_id"];	//所属项目
		stuTableInfo.status = tableData[i]["status"];				//状态  1：正在使用 2：禁用 -1：删除
		stuTableInfo.startTime = tableData[i]["start_time"];		//生效时间，格式 yy-mm-dd hh:MM-ss
		stuTableInfo.endTime = tableData[i]["end_time"];			//失效时间，格式 yy-mm-dd hh:MM-ss	//0:不可租 1:可租

		vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,organId,syscodeSet); 
	}

	// 组装信息
	MsgDoorAdminUserAccess *sendMsg = new MsgDoorAdminUserAccess();
	sendMsg->setCmdID(iCmdId);
	sendMsg->setDataArea(strDataArea);

	sendMsg->setDataList(vTableList);
	sendMsg->setChgType(strChgType);
	sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

	//发送消息
	int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
	delete sendMsg;
	if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
	{
		LOG_ERROR("send msg to mq failed");
		return iRet;
	}

	LOG_DEBUG("LEAVE");
	return iRet;
}

int MsgDealer::Do_Door_AdminUser_Access_Del(const string &strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
	string strDataArea = DATA_AREA_DOOR_ADMINUSER_ACCESS;
	string strKeyId = KEY_DOOR_ADMINUSER_ACCESS;
	string strChgType;
	vecDoorAdminUserAccessTabList  vTableList;
	std::set<std::string> syscodeSet;
	
	RowChange rowChgBody;
	rowChgBody.ParseFromString(strMsg);

	if (protocol::DELETE == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_DEL;
	}
	else
	{
		return SYS_MC_DATA_DROPED;
	}

	TableData tableData;
	parseBeforeColumnData(rowChgBody, tableData);
	for (unsigned int i=0; i<tableData.size(); ++i)
	{
		stDoorAdminUserAccessTab stuTableInfo;

		long organId   = atoi(tableData[i]["community_id"].c_str());
		if (!SubscribeAuth::getInstance()->authByCommunityId(organId))
		{
			LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", organId, g_vCommIdList.getReaderData().size());
			continue;
		}

		stuTableInfo.accessId             = tableData[i]["access_id"];
		stuTableInfo.doorId = tableData[i]["door_id"];
		stuTableInfo.userId = tableData[i]["user_id"];
		stuTableInfo.organId		  = tableData[i]["organ_id"];
		stuTableInfo.communityId		  = tableData[i]["community_id"];
		vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,organId,syscodeSet); 
	}

	MsgDoorAdminUserAccess *sendMsg = new MsgDoorAdminUserAccess();
	sendMsg->setCmdID(iCmdId);
	sendMsg->setDataList(vTableList);
	sendMsg->setDataArea(strDataArea);
	sendMsg->setChgType(strChgType);
	sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

	//发送消息
	int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
	delete sendMsg;
	if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
	{
		LOG_ERROR("send msg to mq failed");
		return iRet;
	}
	LOG_DEBUG("LEAVE");
	return iRet;
}

// mg71-客户门禁授权全量表
int MsgDealer::Do_Door_User_Access_Full_Add_Upd(const string &strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
	string strDataArea = DATA_AREA_DOOR_USER_ACCESS_FULL;
	string strKeyId = KEY_DOOR_USER_ACCESS_FULL;
	string strChgType;
	vecDoorUserAccessFullTabList  vTableList;
	std::set<std::string> syscodeSet;
	
	RowChange rowChgBody;
	rowChgBody.ParseFromString(strMsg);

	if (protocol::INSERT == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_ADD;
	}
	else if (protocol::UPDATE == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_UPD;
	}
	else
	{
		return SYS_MC_DATA_DROPED;
	}

	// 解析表数据
	TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
	"community_id", //
	"access_id",    //授权标识
	"door_id",      //门禁ID
	"door_type",    //授权门禁类型 1:普通门 2：蓝牙门 3：二维码门 4：人脸识别门
	"name", //授权门禁名称
	"flag", //授权门禁标识 0表示大门 1表示楼栋门禁
	"ssid", //授权门禁设备的ssid
	"deviceid",     //授权门禁设备的id
	"devicetype",   //授权门禁设备类型 1: 优家园 2: 亲邻科技 3: 新设备 4: 大豪科技 5: 智锁ikey
	"user_id",      //授权用户ID
	"cust_id",      //授权客户ID
	"cust_name",    //授权客户姓名
	"cust_type",    //授权客户类型 查看类型
	"tel",  //授权客户手机号
	"community_id", //项目标识
	"community_name",       //授权项目名称
	"build_id",     //楼栋标识
	"build_name",   //授权楼栋名称
	"unit_id",      //授权单元ID
	"unit_name",    //授权单元名称
	"house_id",     //授权客户房屋ID
	"room_no",      //授权客户房屋号
	"status",       //状态 1：正在使用 2：禁用 -1：删除
	"start_time",   // 开始时间
	"end_time",     //结束时间
	"create_person",        //授权人
	"create_time",  //授权时间
	};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

	for (unsigned int i=0; i<tableData.size(); ++i)
	{
		stDoorUserAccessFullTab stuTableInfo;

		long communityId   = atoi(tableData[i]["community_id"].c_str());
		if (!SubscribeAuth::getInstance()->authByCommunityId(communityId))
		{
			LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", communityId, g_vCommIdList.getReaderData().size());
			continue;
		}

		stuTableInfo.accessId = tableData[i]["access_id"];	//授权标识
		stuTableInfo.doorId = tableData[i]["door_id"];		//门禁ID
		stuTableInfo.doorType = tableData[i]["door_type"];	//授权门禁类型 1:普通门 2：蓝牙门 3：二维码门 4：人脸识别门
		stuTableInfo.name = tableData[i]["name"];		//授权门禁名称
		stuTableInfo.flag = tableData[i]["flag"];		//授权门禁标识 0表示大门 1表示楼栋门禁
		stuTableInfo.ssid = tableData[i]["ssid"];		//授权门禁设备的ssid
		stuTableInfo.deviceid = tableData[i]["deviceid"];	//授权门禁设备的id
		stuTableInfo.devicetype = tableData[i]["devicetype"]; //授权门禁设备类型 1: 优家园 2: 亲邻科技 3: 新设备 4: 大豪科技 5: 智锁ikey
		stuTableInfo.userId = tableData[i]["user_id"];		//授权用户ID
		stuTableInfo.custId = tableData[i]["cust_id"];		//授权客户ID
		stuTableInfo.custName = tableData[i]["cust_name"];	//授权客户姓名
		stuTableInfo.custType = tableData[i]["cust_type"];	//授权客户类型 查看类型
		stuTableInfo.tel = tableData[i]["tel"];		//授权客户手机号
		stuTableInfo.communityId = tableData[i]["community_id"]; //项目标识
		stuTableInfo.communityName = tableData[i]["community_name"]; //授权项目名称
		stuTableInfo.buildId = tableData[i]["build_id"];	//楼栋标识
		stuTableInfo.buildName = tableData[i]["build_name"];	//授权楼栋名称
		stuTableInfo.unitId = tableData[i]["unit_id"];		//授权单元ID
		stuTableInfo.unitName = tableData[i]["unit_name"];	//授权单元名称
		stuTableInfo.houseId = tableData[i]["house_id"];	//授权客户房屋ID
		stuTableInfo.roomNo = tableData[i]["room_no"];		//授权客户房屋号
		stuTableInfo.status = tableData[i]["status"];		//状态 1：正在使用 2：禁用 -1：删除
		stuTableInfo.startTime = tableData[i]["start_time"];	// 开始时间
		stuTableInfo.endTime = tableData[i]["end_time"];	//结束时间
		stuTableInfo.createPerson = tableData[i]["create_person"];//授权人
		stuTableInfo.createTime = tableData[i]["create_time"];	//授权时间
		vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,communityId,syscodeSet); 
	}

	// 组装信息
	MsgDoorUserAccessFull *sendMsg = new MsgDoorUserAccessFull();
	sendMsg->setCmdID(iCmdId);
	sendMsg->setDataArea(strDataArea);

	sendMsg->setDataList(vTableList);
	sendMsg->setChgType(strChgType);
	sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

	//发送消息
	int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
	delete sendMsg;
	if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
	{
		LOG_ERROR("send msg to mq failed");
		return iRet;
	}

	LOG_DEBUG("LEAVE");
	return iRet;
}

int MsgDealer::Do_Door_User_Access_Full_Del(const string &strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
	string strDataArea = DATA_AREA_DOOR_USER_ACCESS_FULL;
	string strKeyId = KEY_DOOR_USER_ACCESS_FULL;
	string strChgType;
	vecDoorUserAccessFullTabList  vTableList;
	std::set<std::string> syscodeSet;
	
	RowChange rowChgBody;
	rowChgBody.ParseFromString(strMsg);

	if (protocol::DELETE == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_DEL;
	}
	else
	{
		return SYS_MC_DATA_DROPED;
	}

	// 解析表数据
	TableData tableData;
	parseBeforeColumnData(rowChgBody, tableData);
	for (unsigned int i=0; i<tableData.size(); ++i)
	{
		stDoorUserAccessFullTab stuTableInfo;

		long communityId   = atoi(tableData[i]["community_id"].c_str());
		if (!SubscribeAuth::getInstance()->authByCommunityId(communityId))
		{
			LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", communityId, g_vCommIdList.getReaderData().size());
			continue;
		}

		stuTableInfo.accessId = tableData[i]["access_id"];	//授权标识
		stuTableInfo.communityId = tableData[i]["community_id"]; //项目标识
		vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,communityId,syscodeSet);
	}

	// 组装信息
	MsgDoorUserAccessFull *sendMsg = new MsgDoorUserAccessFull();
	sendMsg->setCmdID(iCmdId);
	sendMsg->setDataArea(strDataArea);

	sendMsg->setDataList(vTableList);
	sendMsg->setChgType(strChgType);
	sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

	//发送消息
	int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
	delete sendMsg;
	if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
	{
		LOG_ERROR("send msg to mq failed");
		return iRet;
	}

	LOG_DEBUG("LEAVE");
	return iRet;
}

int MsgDealer::Do_Cust_Visit_Log_Add_Upd(const string &strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
	string strDataArea = DATA_AREA_CUST_VISIT_LOG;
	string strKeyId = KEY_CUST_VISIT_LOG;
	string strChgType;
	vecstCustVisitLogTabList  vTableList;
	std::set<std::string> syscodeSet;
	
	RowChange rowChgBody;
	rowChgBody.ParseFromString(strMsg);

	if (protocol::INSERT == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_ADD;
	}
	else if (protocol::UPDATE == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_UPD;
	}
	else
	{
		return SYS_MC_DATA_DROPED;
	}

	// 解析表数据
	TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"community_id", //
			"cust_visit_id",        //访问信息ID
			"cust_id",      //客户ID
			"cust_name",    //访客姓名
			"cust_phone",   //访客手机号码
			"card_type",    //访客证件类型
			"card_nbr",     //访客证件号码
			"visit_cust_id",        //访问客户ID
			"visit_cust_name",      //访问客户姓名
			"visit_person_type",    //访问客户性质:1-个人客户2-企业客户
			"visit_cust_phone ",    //访问客户手机号
			"visit_house_id",       //访问房间号
			"visit_begin_time",     //访问开始时间
			"visit_end_time",       //访问结束时间
			"crt_time",     //COMMENT
			"visit_note",   //来访事宜
			"visit_desc",   //备注
			"leave_time",   //离场时间
			"community_id", //小区ID
			"car_id",       //访客车辆id
			"car_nbr",      //访客车辆号码
			"car_brand",    //访客车辆品牌
			"car_color",    //访客车辆颜色
			"mark_in_user_id",      //进入登记人(员工ID)
			"mark_out_user_id",     //离开登记人(员工ID)
			"book_time",    //预约访问时间
			"door_ids",     //门禁ID中间逗号分割
			"total_num",    //访客可通行次数
			"face_path",    //人脸头像地址
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

	for (unsigned int i=0; i<tableData.size(); ++i)
	{
		stCustVisitLogTab stuTableInfo;

		long communityId   = atoi(tableData[i]["community_id"].c_str());
		if (!SubscribeAuth::getInstance()->authByCommunityId(communityId))
		{
			LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", communityId, g_vCommIdList.getReaderData().size());
			continue;
		}

		stuTableInfo.custVisitId = tableData[i]["cust_visit_id"];	//访问信息ID
		stuTableInfo.custId = tableData[i]["cust_id"];	//客户ID
		stuTableInfo.custName = tableData[i]["cust_name"];	//访客姓名
		stuTableInfo.custPhone = tableData[i]["cust_phone"];	//访客手机号码
		stuTableInfo.cardType = tableData[i]["card_type"];	//访客证件类型
		stuTableInfo.cardNbr = tableData[i]["card_nbr"];	//访客证件号码
		stuTableInfo.visitCustId = tableData[i]["visit_cust_id"];	//访问客户ID
		stuTableInfo.visitCustName = tableData[i]["visit_cust_name"];	//访问客户姓名
		stuTableInfo.visitPersonType = tableData[i]["visit_person_type"];	//访问客户性质:1-个人客户2-企业客户
		stuTableInfo.visitCustPhone = tableData[i]["visit_cust_phone "];	//访问客户手机号
		stuTableInfo.visitHouseId = tableData[i]["visit_house_id"];	//访问房间号
		stuTableInfo.visitBeginTime = tableData[i]["visit_begin_time"];	//访问开始时间
		stuTableInfo.visitEndTime = tableData[i]["visit_end_time"];	//访问结束时间
		stuTableInfo.crtTime = tableData[i]["crt_time"];	//COMMENT
		stuTableInfo.visitNote = tableData[i]["visit_note"];	//来访事宜
		stuTableInfo.visitDesc = tableData[i]["visit_desc"];	//备注
		stuTableInfo.leaveTime = tableData[i]["leave_time"];	//离场时间
		stuTableInfo.communityId = tableData[i]["community_id"];	//小区ID
		stuTableInfo.carId = tableData[i]["car_id"];	//访客车辆id
		stuTableInfo.carNbr = tableData[i]["car_nbr"];	//访客车辆号码
		stuTableInfo.carBrand = tableData[i]["car_brand"];	//访客车辆品牌
		stuTableInfo.carColor = tableData[i]["car_color"];	//访客车辆颜色
		stuTableInfo.markInUserId = tableData[i]["mark_in_user_id"];	//进入登记人(员工ID)
		stuTableInfo.markOutUserId = tableData[i]["mark_out_user_id"];	//离开登记人(员工ID)
		stuTableInfo.bookTime = tableData[i]["book_time"];	//预约访问时间
		stuTableInfo.doorIds = tableData[i]["door_ids"];	//门禁ID中间逗号分割
		stuTableInfo.totalNum = tableData[i]["total_num"];	//访客可通行次数
		stuTableInfo.facePath = tableData[i]["face_path"];	//人脸头像地址

		vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,communityId,syscodeSet);
	}

	// 组装信息
	MsgCustVisitLog *sendMsg = new MsgCustVisitLog();
	sendMsg->setCmdID(iCmdId);
	sendMsg->setDataArea(strDataArea);

	sendMsg->setDataList(vTableList);
	sendMsg->setChgType(strChgType);
	sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

	//发送消息
	int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
	delete sendMsg;
	if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
	{
		LOG_ERROR("send msg to mq failed");
		return iRet;
	}

	LOG_DEBUG("LEAVE");
	return iRet;
}

int MsgDealer::Do_Cust_Visit_Log_Del(const string &strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
	string strDataArea = DATA_AREA_CUST_VISIT_LOG;
	string strKeyId = KEY_CUST_VISIT_LOG;
	string strChgType;
	vecstCustVisitLogTabList  vTableList;
	std::set<std::string> syscodeSet;
	
	RowChange rowChgBody;
	rowChgBody.ParseFromString(strMsg);

	if (protocol::DELETE == rowChgBody.eventtype())
	{
		strChgType = CHANGE_TYPE_DEL;
	}
	else
	{
		return SYS_MC_DATA_DROPED;
	}

	// 解析表数据
	TableData tableData;
	parseBeforeColumnData(rowChgBody, tableData);
	for (unsigned int i=0; i<tableData.size(); ++i)
	{
		stCustVisitLogTab stuTableInfo;

		long communityId   = atoi(tableData[i]["community_id"].c_str());
		if (!SubscribeAuth::getInstance()->authByCommunityId(communityId))
		{
			LOG_INFO("community_id=[%ld] list size=[%d] dont't need deal, continue", communityId, g_vCommIdList.getReaderData().size());
			continue;
		}

		stuTableInfo.custVisitId = tableData[i]["cust_visit_id"];	//访问信息ID
		stuTableInfo.custId = tableData[i]["cust_id"];				//客户ID
		stuTableInfo.communityId = tableData[i]["community_id"];	//小区ID
		stuTableInfo.carId = tableData[i]["car_id"];				//访客车辆id

		vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,communityId,syscodeSet);
	}

	// 组装信息
	MsgCustVisitLog *sendMsg = new MsgCustVisitLog();
	sendMsg->setCmdID(iCmdId);
	sendMsg->setDataArea(strDataArea);

	sendMsg->setDataList(vTableList);
	sendMsg->setChgType(strChgType);
	sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

	//发送消息
	int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
	delete sendMsg;
	if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
	{
		LOG_ERROR("send msg to mq failed");
		return iRet;
	}

	LOG_DEBUG("LEAVE");
	return iRet;
}


// POST73-岗位信息
int MsgDealer::Do_Post_Add_Upd(const string& strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_POST;
    string strKeyId = KEY_POST;
    string strChgType;
    vecPostList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"organ_id",     //
			"post_id",      //岗位Id
			"organ_id",     //组织机构Id
			"post_name",    //岗位名称
			"post_code",    //岗位编码
			"parent_post_id",       //上级岗位/岗位大类
			"post_type",    //岗位类型
			"responsibilities",     //岗位职责
			"level",        //岗位级别
			"post_desc",    //岗位概述
			"status",       //岗位状态 0启用 1禁用
			"create_by",    //创建人
			"create_time",  //创建时间
			"update_by",    //修改人
			"update_time",  //修改时间
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuPostTab stuTableInfo;

        stuTableInfo.organ_id   = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_INFO("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vCommIdList.getReaderData().size());
            continue;
        }

		stuTableInfo.post_id			= atoi(tableData[i]["post_id"].c_str());	//岗位Id
		stuTableInfo.organ_id			= atoi(tableData[i]["organ_id"].c_str());	//组织机构Id
		stuTableInfo.post_name			= tableData[i]["post_name"].c_str();		//岗位名称
		stuTableInfo.post_code			= tableData[i]["post_code"].c_str();		//岗位编码
		stuTableInfo.parent_post_id		= atoi(tableData[i]["parent_post_id"].c_str());	//上级岗位/岗位大类
		stuTableInfo.post_type			= atoi(tableData[i]["post_type"].c_str());		//岗位类型
		stuTableInfo.responsibilities	= tableData[i]["responsibilities"].c_str();		//岗位职责
		stuTableInfo.level				= atoi(tableData[i]["level"].c_str());			//岗位级别
		stuTableInfo.post_desc			= tableData[i]["post_desc"].c_str();			//岗位概述
		stuTableInfo.status				= atoi(tableData[i]["status"].c_str());			//岗位状态 0启用 1禁用
		stuTableInfo.create_by			= atoi(tableData[i]["create_by"].c_str());		//创建人
		stuTableInfo.create_time		= tableData[i]["create_time"].c_str();			//创建时间
		stuTableInfo.update_by			= atoi(tableData[i]["update_by"].c_str());		//修改人
		stuTableInfo.update_time		= tableData[i]["update_time"].c_str();			//修改时间
			
        vTableList.push_back(stuTableInfo); 

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    // 组装信息
    MsgPost *sendMsg = new MsgPost();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;

}

int MsgDealer::Do_Post_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_POST;
    string strKeyId = KEY_POST;
    string strChgType;
    vecPostList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuPostTab stuTableInfo;
        
        stuTableInfo.organ_id   = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vCommIdList.getReaderData().size());
            continue;
        }
               
        stuTableInfo.post_id             = atoi(tableData[i]["post_id"].c_str());
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,stuTableInfo.organ_id,0,syscodeSet);
    }

    MsgPost *sendMsg = new MsgPost();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
	return iRet;
}

// POST74-人员与岗位关系
int MsgDealer::Do_UserPostRel_Add_Upd(const string& strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_USER_POST_REL;
    string strKeyId = KEY_USER_POST_REL;
    string strChgType;
    vecUserPostRelList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"rel_id",       //关系Id
			"user_id",      //用户Id
			"post_id",      //岗位id
			"create_by",    //创建人
			"create_time",  //创建时间
		};
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuUserPostRelTab stuTableInfo;

		/*
        stuTableInfo.organ_id   = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.community_id))
        {
            LOG_INFO("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        */

		stuTableInfo.rel_id		= atoi(tableData[i]["rel_id"].c_str());		//关系Id
		stuTableInfo.user_id	= atoi(tableData[i]["user_id"].c_str());	//用户Id
		stuTableInfo.post_id	= atoi(tableData[i]["post_id"].c_str());	//岗位id
		stuTableInfo.create_by	= atoi(tableData[i]["create_by"].c_str());	//创建人
		stuTableInfo.create_time= tableData[i]["create_time"].c_str();		//创建时间
			
        vTableList.push_back(stuTableInfo);        
    }

    // 组装信息
    MsgUserPostRel *sendMsg = new MsgUserPostRel();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;

}

int MsgDealer::Do_UserPostRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_USER_POST_REL;
    string strKeyId = KEY_USER_POST_REL;
    string strChgType;
    vecUserPostRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuUserPostRelTab stuTableInfo;

		/*
        stuTableInfo.organ_id   = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(stuTableInfo.organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", stuTableInfo.organ_id, g_vCommIdList.getReaderData().size());
            continue;
        }
        */
               
        stuTableInfo.rel_id             = atoi(tableData[i]["rel_id"].c_str());
		stuTableInfo.post_id            = atoi(tableData[i]["post_id"].c_str());
        vTableList.push_back(stuTableInfo);
    }

    MsgUserPostRel *sendMsg = new MsgUserPostRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);

	//没有organ_id、community_id鉴权，获取所有订阅了该数据域的basecode
	SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,0,0,syscodeSet);
	sendMsg->setAreaCodeList(syscodeSet);
	
    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
	return iRet;
}

// 75-设备属性与组织机构关系表
int MsgDealer::Do_EquipmentAttrOrganRel_Add_Upd(const string& strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIPMENT_ATTR_ORGAN_REL;
    string strKeyId = KEY_EQUIPMENT_ATTR_ORGAN_REL;
    string strChgType;
    vecEquipmentAttrOrganRelList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"equipment_attr_organ_rel_id",
			"equipment_id",
			"equipment_attr_id",
			"organ_id",
			"crt_time",
			"equipment_attr_src_type",
			"check_type",			//1为巡检,2为保养,3巡检保养都适用
			"community_type",		//适用业态,多个业态中间以逗号分隔
			"default_val",			//属性默认值
			"default_flag",			//是否默认1默认0不默认
			"equipment_name",		//设备名称
			"equipment_attr_name",	//属性名称
			"organ_name",			//组织机构名称
			"equipment_attr_type",	//属性类型
			"export"				//0不可导 1 可导出
		};
			
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i = 0; i<tableData.size(); ++i)
    {
        stuEquipmentAttrOrganRelTab stuTableInfo;

        long organ_id = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(organ_id))
        {
            LOG_INFO("organ_id=[%ld] list size=[%d] dont't need deal, continue", organ_id, g_vCommIdList.getReaderData().size());
            continue;
        }

		stuTableInfo.equipment_attr_organ_rel_id	= tableData[i]["equipment_attr_organ_rel_id"].c_str();
		stuTableInfo.equipment_id					= tableData[i]["equipment_id"].c_str();
		stuTableInfo.equipment_attr_id				= tableData[i]["equipment_attr_id"].c_str();
		stuTableInfo.organ_id						= tableData[i]["organ_id"].c_str();
		stuTableInfo.crt_time						= tableData[i]["crt_time"].c_str();
		stuTableInfo.equipment_attr_src_type		= tableData[i]["equipment_attr_src_type"].c_str();
		stuTableInfo.check_type						= tableData[i]["check_type"].c_str();		//1为巡检,2为保养,3巡检保养都适用
		stuTableInfo.community_type					= tableData[i]["community_type"].c_str();	//适用业态,多个业态中间以逗号分隔
		stuTableInfo.default_val					= tableData[i]["default_val"].c_str();		//属性默认值
		stuTableInfo.default_flag					= tableData[i]["default_flag"].c_str();		//是否默认1默认0不默认
		stuTableInfo.equipment_name					= tableData[i]["equipment_name"].c_str();	//设备名称
		stuTableInfo.equipment_attr_name			= tableData[i]["equipment_attr_name"].c_str();	//属性名称
		stuTableInfo.organ_name						= tableData[i]["organ_name"].c_str();			//组织机构名称
		stuTableInfo.equipment_attr_type			= tableData[i]["equipment_attr_type"].c_str();	//属性类型
		stuTableInfo.str_export							= tableData[i]["export"].c_str();				//0不可导 1 可导出
			
        vTableList.push_back(stuTableInfo); 

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,organ_id,0,syscodeSet);
    }

    // 组装信息
    MsgEquipmentAttrOrganRel *sendMsg = new MsgEquipmentAttrOrganRel();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;
}

int MsgDealer::Do_EquipmentAttrOrganRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIPMENT_ATTR_ORGAN_REL;
    string strKeyId = KEY_EQUIPMENT_ATTR_ORGAN_REL;
    string strChgType;
    vecEquipmentAttrOrganRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
	
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipmentAttrOrganRelTab stuTableInfo;
        
        long organ_id = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", organ_id, g_vCommIdList.getReaderData().size());
            continue;
        }
               
        stuTableInfo.equipment_attr_organ_rel_id = tableData[i]["equipment_attr_organ_rel_id"].c_str();
		stuTableInfo.organ_id 					 = tableData[i]["organ_id"].c_str();
		
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,organ_id,0,syscodeSet);
    }

    MsgEquipmentAttrOrganRel *sendMsg = new MsgEquipmentAttrOrganRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
	return iRet;
}

// 76-设备类型与组织机构关系
int MsgDealer::Do_EquipmentOrganRel_Add_Upd(const string& strMsg, const int iCmdId)
{
	LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIPMENT_ORGAN_REL;
    string strKeyId = KEY_EQUIPMENT_ORGAN_REL;
    string strChgType;
    vecEquipmentOrganRelList  vTableList;
    std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::INSERT == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_ADD;
    }
    else if (protocol::UPDATE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_UPD;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    // 解析表数据
    TableData tableData;
	static const std::set<std::string > t_setSelectFeild = {
			"equipment_organ_rel_id",
			"equipment_id",
			"organ_id",
			"crt_time",
			"organ_name",		//组织机构名称
			"equipment_name",	//设备名称
			"up_node_id",		//上级节点id，物业下第一级节点，up_node_id为-1
			"up_node_name",		//上级节点名称',
			"equipment_code_type",	//设备管控类别
			"equipment_ids", 		//上级及本级equipment_id拼成的字符串
			"equipment_names",		//当前节点全名称
			"copy_equipment_id" 	//复制来源设备类型id
		};
			
	parseAfterColumnData(rowChgBody, tableData, t_setSelectFeild);
	if (tableData.empty())
	{
		LOG_INFO("the monitored fields not update");
		return SYS_MC_DATA_DROPED;
	}

    for (unsigned int i = 0; i<tableData.size(); ++i)
    {
        stuEquipmentOrganRelTab stuTableInfo;

        long organ_id = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(organ_id))
        {
            LOG_INFO("organ_id=[%ld] list size=[%d] dont't need deal, continue", organ_id, g_vCommIdList.getReaderData().size());
            continue;
        }
		
		stuTableInfo.equipment_organ_rel_id = tableData[i]["equipment_organ_rel_id"].c_str();
		stuTableInfo.equipment_id			= tableData[i]["equipment_id"].c_str();
		stuTableInfo.organ_id				= tableData[i]["organ_id"].c_str();
		stuTableInfo.crt_time				= tableData[i]["crt_time"].c_str();
		stuTableInfo.organ_name				= tableData[i]["organ_name"].c_str();		//组织机构名称
		stuTableInfo.equipment_name			= tableData[i]["equipment_name"].c_str();	//设备名称
		stuTableInfo.up_node_id				= tableData[i]["up_node_id"].c_str();		//上级节点id，物业下第一级节点，up_node_id为-1
		stuTableInfo.up_node_name			= tableData[i]["up_node_name"].c_str();		//上级节点名称',
		stuTableInfo.equipment_code_type	= tableData[i]["equipment_code_type"].c_str();	//设备管控类别
		stuTableInfo.equipment_ids			= tableData[i]["equipment_ids"].c_str();		//上级及本级equipment_id拼成的字符串
		stuTableInfo.equipment_names		= tableData[i]["equipment_names"].c_str();		//当前节点全名称
		stuTableInfo.copy_equipment_id		= tableData[i]["copy_equipment_id"].c_str();	//复制来源设备类型id
		
        vTableList.push_back(stuTableInfo); 

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,organ_id,0,syscodeSet);
    }

    // 组装信息
    MsgEquipmentOrganRel *sendMsg = new MsgEquipmentOrganRel();
    sendMsg->setCmdID(iCmdId);    
    sendMsg->setDataArea(strDataArea);
    
    sendMsg->setDataList(vTableList);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);  
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }

    LOG_DEBUG("LEAVE");
    return iRet;	
}

int MsgDealer::Do_EquipmentOrganRel_Del(const string& strMsg, const int iCmdId)
{
    LOG_DEBUG("ENTER");
    string strDataArea = DATA_AREA_EQUIPMENT_ORGAN_REL;
    string strKeyId = KEY_EQUIPMENT_ORGAN_REL;
    string strChgType;
    vecEquipmentOrganRelList  vTableList;
	std::set<std::string> syscodeSet;
	
    RowChange rowChgBody;
    rowChgBody.ParseFromString(strMsg);

    if (protocol::DELETE == rowChgBody.eventtype())
    {
        strChgType = CHANGE_TYPE_DEL;
    }
    else
    {
        return SYS_MC_DATA_DROPED;
    }

    TableData tableData;
    parseBeforeColumnData(rowChgBody, tableData);
	
    for (unsigned int i=0; i<tableData.size(); ++i)
    {
        stuEquipmentOrganRelTab stuTableInfo;
        
       	long organ_id   = atoi(tableData[i]["organ_id"].c_str());
        if (!SubscribeAuth::getInstance()->authByOrganId(organ_id))
        {
            LOG_DEBUG("organ_id=[%ld] list size=[%d] dont't need deal, continue", organ_id, g_vCommIdList.getReaderData().size());
            continue;
        }
               
        stuTableInfo.equipment_organ_rel_id	= tableData[i]["equipment_organ_rel_id"].c_str();
		stuTableInfo.organ_id				= tableData[i]["organ_id"].c_str();
        vTableList.push_back(stuTableInfo);

		//获取订阅的basecode
		SubscribeAuth::getInstance()->getSysCodesByAreaCode(strDataArea,organ_id,0,syscodeSet);
    }

    MsgEquipmentOrganRel *sendMsg = new MsgEquipmentOrganRel();
    sendMsg->setCmdID(iCmdId);
    sendMsg->setDataList(vTableList);
    sendMsg->setDataArea(strDataArea);
    sendMsg->setChgType(strChgType);
    sendMsg->setKeyId(strKeyId);
	sendMsg->setAreaCodeList(syscodeSet);

    //发送消息
    int iRet = m_sendHandler->Do_MqMsg_Send(sendMsg);
    delete sendMsg;
    if (iRet != SYS_ERR_SUCCESS && iRet != SYS_MC_DATA_DROPED)
    {
        LOG_ERROR("send msg to mq failed");
        return iRet;
    }
    LOG_DEBUG("LEAVE");
	return iRet;
}


