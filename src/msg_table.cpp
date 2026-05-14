/********************************************
 **  模块名称：msg_table.cpp
 **  模块功能:
 **  模块简述: 内部消息类,用于内部消息队列消息传递(数据库表结构容器)
 **  编 写 人: lzw978
 **  日    期: 2017.07.25
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/

#include "msg_table.h"

// 组织机构信息表
void MsgOrgan::setDataList(vecOrganList &dataList)
{
    m_dataList.swap(dataList);
}
vecOrganList& MsgOrgan::getDataList()
{
    return m_dataList;
}


// 项目信息表
void MsgCommunity::setDataList(vecTbUhomeCommList & dataList)
{
    m_dataList.swap(dataList);
}
vecTbUhomeCommList& MsgCommunity::getDataList()
{
    return m_dataList;
}


// 位置信息表
void MsgPosition::setDataList(vecTbUhomeCommPosiList & dataList)
{
    m_dataList.swap(dataList);
}
vecTbUhomeCommPosiList& MsgPosition::getDataList()
{
    return m_dataList;
}


// 区域信息表
void MsgArea::setDataList(vecTbUhomeAreaList & dataList)
{
    m_dataList.swap(dataList);
}
vecTbUhomeAreaList& MsgArea::getDataList()
{
    return m_dataList;
}

// 楼栋信息表
void MsgBuild::setDataList(vecTbUhomeBuildList & dataList)
{
    m_dataList.swap(dataList);
}
vecTbUhomeBuildList& MsgBuild::getDataList()
{
    return m_dataList;
}


// 单元信息表
void MsgUnit::setDataList(vecTbUhomeBuildUnitList & dataList)
{
    m_dataList.swap(dataList);
}
vecTbUhomeBuildUnitList& MsgUnit::getDataList()
{
    return m_dataList;
}


// 房屋信息表
void MsgHouse::setDataList(vecTbUhomeHouseList &dataList)
{
    m_dataList.swap(dataList);
}
vecTbUhomeHouseList& MsgHouse::getDataList()
{
    return m_dataList;
}


// 用户信息表
void MsgUser::setDataList(vecTbUhomeAdminUserList & dataList)
{
    m_dataList.swap(dataList);
}
vecTbUhomeAdminUserList& MsgUser::getDataList()
{
    return m_dataList;
}


// 客户信息表
void MsgCustomer::setDataList(vecCustomerList & dataList)
{
    m_dataList.swap(dataList);
}
vecCustomerList& MsgCustomer::getDataList()
{
    return m_dataList;
}


// 客户与房屋关系表
void MsgRelation::setDataList(vecCustHouseList & dataList)
{
    m_dataList.swap(dataList);
}
vecCustHouseList& MsgRelation::getDataList()
{
    return m_dataList;
}


// 车场信息表
void MsgCarParking::setDataList(vecParkingPlaceInfList& dataList)
{
    m_dataList.swap(dataList);
}
vecParkingPlaceInfList& MsgCarParking::getDataList()
{
    return m_dataList;
}

// 设备设施表
void MsgEquipment::setDataList(vecEquipMentInfoList& dataList)
{
    m_dataList.swap(dataList);
}
vecEquipMentInfoList& MsgEquipment::getDataList()
{
    return m_dataList;
}

// 项目和组织关系表
void MsgOrgComRel::setDataList(vecOrganComRelList &dataList)
{
    m_dataList.swap(dataList);
}
vecOrganComRelList& MsgOrgComRel::getDataList()
{
    return m_dataList;
}

// 自定义区域表
void MsgCustAreaRel::setDataList(vecOrganAreaRelList &dataList)
{
    m_dataList.swap(dataList);
}
vecOrganAreaRelList& MsgCustAreaRel::getDataList()
{
    return m_dataList;
}

// 车位信息表
void MsgCarPlace::setDataList(vecParkingTabList &dataList)
{
    m_dataList.swap(dataList);
}
vecParkingTabList& MsgCarPlace::getDataList()
{
    return m_dataList;
}

// 客户房屋车位关系表
void MsgCustCarRel::setDataList(vecCustCarRelList &dataList)
{
    m_dataList.swap(dataList);
}
vecCustCarRelList& MsgCustCarRel::getDataList()
{
    return m_dataList;
}

// 职位信息表
void MsgJobTitle::setDataList(vecJobTitleList &dataList)
{
    m_DataList.swap(dataList);
}
vecJobTitleList& MsgJobTitle::getDataList()
{
    return m_DataList;
}

// TODO 用户信息
// 道闸信息
void MsgParkingEquipment::setDataList(vecParkingEquipmentList &dataList)
{
    m_DataList.swap(dataList);
}
vecParkingEquipmentList& MsgParkingEquipment::getDataList()
{
    return m_DataList;
}

// 道闸与月卡授权
void MsgParkingEquipAuth::setDataList(vecParkingEquipAuthList &dataList)
{
    m_DataList.swap(dataList);
}
vecParkingEquipAuthList& MsgParkingEquipAuth::getDataList()
{
    return m_DataList;
}

// 业主停车卡关系
void MsgBillOwnerParkingCardRel::setDataList(vecBillOwnerParkingCardRelList &dataList)
{
    m_DataList.swap(dataList);
}
vecBillOwnerParkingCardRelList& MsgBillOwnerParkingCardRel::getDataList()
{
    return m_DataList;
}

// 月卡定义信息
void MsgBillParkingCardDef::setDataList(vecBillParkingCardDefList &dataList)
{
    m_DataList.swap(dataList);
}
vecBillParkingCardDefList& MsgBillParkingCardDef::getDataList()
{
    return m_DataList;
}

// 设备类型信息
void MsgTbUhomeEquipment::setDataList(vecTbUhomeEquipmentList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeEquipmentList& MsgTbUhomeEquipment::getDataList()
{
    return m_DataList;
}

// 设备属性
void MsgTbUhomeEquipmentAttr::setDataList(vecTbUhomeEquipmentAttrList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeEquipmentAttrList& MsgTbUhomeEquipmentAttr::getDataList()
{
    return m_DataList;
}

// 设备属性值
void MsgTbUhomeEquipmentAttrVal::setDataList(vecTbUhomeEquipmentAttrValList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeEquipmentAttrValList& MsgTbUhomeEquipmentAttrVal::getDataList()
{
    return m_DataList;
}

// 设备实例信息
void MsgTbUhomeEquipmentInst::setDataList(vecTbUhomeEquipmentInstList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeEquipmentInstList& MsgTbUhomeEquipmentInst::getDataList()
{
    return m_DataList;
}

// 设备实例属性
void MsgTbUhomeEquipmentInstAttr::setDataList(vecTbUhomeEquipmentInstAttrList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeEquipmentInstAttrList& MsgTbUhomeEquipmentInstAttr::getDataList()
{
    return m_DataList;
}

// 设备实例关系信息
void MsgEquipmentInstRel::setDataList(vecEquipmentInstRelList &dataList)
{
    m_DataList.swap(dataList);
}
vecEquipmentInstRelList& MsgEquipmentInstRel::getDataList()
{
    return m_DataList;
}

// 门禁
void MsgTbUhomeDoor::setDataList(vecTbUhomeDoorList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeDoorList& MsgTbUhomeDoor::getDataList()
{
    return m_DataList;
}

// 门禁授权
void MsgTbUhomeUserAccess::setDataList(vecTbUhomeUserAccessList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeUserAccessList& MsgTbUhomeUserAccess::getDataList()
{
    return m_DataList;
}

// 管家与区域关系
void MsgTbUhomeUserAreaRel::setDataList(vecTbUhomeUserAreaRelList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeUserAreaRelList& MsgTbUhomeUserAreaRel::getDataList()
{
    return m_DataList;
}

// 车辆信息
void MsgTbUhomeCarInfo::setDataList(vecTbUhomeCarInfoList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeCarInfoList& MsgTbUhomeCarInfo::getDataList()
{
    return m_DataList;
}

// 客户与电梯门禁关系
// 员工与电梯关系
// 员工与门禁关系

// 车场区域
void MsgTbUhomePlaceArea::setDataList(vecTbUhomePlaceAreaList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomePlaceAreaList& MsgTbUhomePlaceArea::getDataList()
{
    return m_DataList;
}

// 车道信息
void MsgParkingLane::setDataList(vecParkingLaneList &dataList)
{
    m_DataList.swap(dataList);
}
vecParkingLaneList& MsgParkingLane::getDataList()
{
    return m_DataList;
}

// 出入口信息
void MsgParkingDoor::setDataList(vecParkingDoorList &dataList)
{
    m_DataList.swap(dataList);
}
vecParkingDoorList& MsgParkingDoor::getDataList()
{
    return m_DataList;
}

// 设备属性与属性值关系表
void MsgTbUhomeEquipmentAttrValRel::setDataList(vecTbUhomeEquipmentAttrValRelList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeEquipmentAttrValRelList& MsgTbUhomeEquipmentAttrValRel::getDataList()
{
    return m_DataList;
}

// 设备与属性关系表
void MsgTbUhomeEquipmentAttrRel::setDataList(vecTbUhomeEquipmentAttrRelList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeEquipmentAttrRelList& MsgTbUhomeEquipmentAttrRel::getDataList()
{
    return m_DataList;
}

// 停车卡
void MsgBillParkingCard::setDataList(vecBillParkingCardList &dataList)
{
    m_DataList.swap(dataList);
}
vecBillParkingCardList& MsgBillParkingCard::getDataList()
{
    return m_DataList;
}

// 卡类型信息
void MsgParkingCardTypeAuth::setDataList(vecParkingCardTypeAuthList &dataList)
{
    m_DataList.swap(dataList);
}
vecParkingCardTypeAuthList& MsgParkingCardTypeAuth::getDataList()
{
    return m_DataList;
}

// 岗亭信息
void MsgParkingSentry::setDataList(vecParkingSentryList &dataList)
{
    m_DataList.swap(dataList);
}
vecParkingSentryList& MsgParkingSentry::getDataList()
{
    return m_DataList;
}

// 设备数据采集明细属性
void MsgEquipTemplateAttr::setDataList(vecEquipmentDtTemplateDetailAttrList &dataList)
{
    m_DataList.swap(dataList);
}
vecEquipmentDtTemplateDetailAttrList& MsgEquipTemplateAttr::getDataList()
{
    return m_DataList;
}

// 设备阀值明细属性
void MsgEquipThresholdAttr::setDataList(vecEquipmentThresHoldAttrList &dataList)
{
    m_DataList.swap(dataList);
}
vecEquipmentThresHoldAttrList& MsgEquipThresholdAttr::getDataList()
{
    return m_DataList;
}

// 月卡类型车位关系
void MsgCardTypeParkingRel::setDataList(vecCardTypeParkingRelList &dataList)
{
    m_DataList.swap(dataList);
}
vecCardTypeParkingRelList& MsgCardTypeParkingRel::getDataList()
{
    return m_DataList;
}

// 楼层表
void MsgTbUhomeFloor::setDataList(vecStuTbUhomeFloorList &dataList)
{
    m_DataList.swap(dataList);
}
vecStuTbUhomeFloorList& MsgTbUhomeFloor::getDataList()
{
    return m_DataList;
}

// 租赁逻辑资源表
void MsgResLease::setDataList(vecStuResLeaseList &dataList)
{
    m_DataList.swap(dataList);
}
vecStuResLeaseList& MsgResLease::getDataList()
{
    return m_DataList;
}

// 账目信息
void MsgAcctItemType::setDataList(vecAcctItemTypeList &dataList)
{
    m_DataList.swap(dataList);
}
vecAcctItemTypeList& MsgAcctItemType::getDataList()
{
    return m_DataList;
}

// 费用科目组信息
void MsgFeeGroupType::setDataList(vecFeeGroupTypeList &dataList)
{
    m_DataList.swap(dataList);
}
vecFeeGroupTypeList& MsgFeeGroupType::getDataList()
{
    return m_DataList;
}

// 费用科目
void MsgFeeItemType::setDataList(vecFeeItemTypeList &dataList)
{
    m_DataList.swap(dataList);
}
vecFeeItemTypeList& MsgFeeItemType::getDataList()
{
    return m_DataList;
}

// 账目类型与费用科目关系
void MsgBillAcctFeeItem::setDataList(vecBillAcctFeeItemList &dataList)
{
    m_DataList.swap(dataList);
}
vecBillAcctFeeItemList& MsgBillAcctFeeItem::getDataList()
{
    return m_DataList;
}

// 省市区字典表
void MsgTbUhomeRegion::setDataList(vecTbUhomeRegionList &dataList)
{
    m_DataList.swap(dataList);
}
vecTbUhomeRegionList& MsgTbUhomeRegion::getDataList()
{
    return m_DataList;
}

// 黑白名单
void MsgPersonBlackWhite::setDataList(vecPersonBlackWhiteList &dataList)
{
    m_DataList.swap(dataList);
}
vecPersonBlackWhiteList& MsgPersonBlackWhite::getDataList()
{
    return m_DataList;
}

// 土地
void MsgBlank::setDataList(vecBlankList &dataList)
{
    m_DataList.swap(dataList);
}
vecBlankList& MsgBlank::getDataList()
{
    return m_DataList;
}

// 公共区域
void MsgPubArea::setDataList(vecPubAreaList &dataList)
{
    m_DataList.swap(dataList);
}
vecPubAreaList& MsgPubArea::getDataList()
{
    return m_DataList;
}

// 场地
void MsgField::setDataList(vecFieldList &dataList)
{
    m_DataList.swap(dataList);
}
vecFieldList& MsgField::getDataList()
{
    return m_DataList;
}

// 广告位
void MsgBillboard::setDataList(vecBillboardList &dataList)
{
    m_DataList.swap(dataList);
}
vecBillboardList& MsgBillboard::getDataList()
{
    return m_DataList;
}

// 岗位信息
void MsgPost::setDataList(vecPostList &dataList)
{
    m_DataList.swap(dataList);
}
vecPostList& MsgPost::getDataList()
{
    return m_DataList;
}

// 人员与岗位关系
void MsgUserPostRel::setDataList(vecUserPostRelList &dataList)
{
    m_DataList.swap(dataList);
}
vecUserPostRelList& MsgUserPostRel::getDataList()
{
    return m_DataList;
}

// 设备属性与组织机构关系表
void MsgEquipmentAttrOrganRel::setDataList(vecEquipmentAttrOrganRelList &dataList)
{
	m_DataList.swap(dataList);
}
vecEquipmentAttrOrganRelList& MsgEquipmentAttrOrganRel::getDataList()
{
	return m_DataList;
}

// 设备类型与组织机构关系
void MsgEquipmentOrganRel::setDataList(vecEquipmentOrganRelList &dataList)
{
	m_DataList.swap(dataList);
}
vecEquipmentOrganRelList& MsgEquipmentOrganRel::getDataList()
{
	return m_DataList;
}




