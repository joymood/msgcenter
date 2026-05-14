/********************************************
**  模块名称：msg_table.h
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
#ifndef __MSG_TABLE_H__
#define __MSG_TABLE_H__

#include "msg.h"
#include "datatypes.h"


// 组织机构信息类
class MsgOrgan : public Msg
{
public:
    MsgOrgan(){}
    ~MsgOrgan(){}
    void setDataList(vecOrganList &dataList);
    vecOrganList& getDataList();
private:
    vecOrganList m_dataList;
};

// 项目信息信息类
class MsgCommunity : public Msg
{
public:
    MsgCommunity(){}
    ~MsgCommunity(){}
    void setDataList(vecTbUhomeCommList &dataList);
    vecTbUhomeCommList& getDataList();
private:
    vecTbUhomeCommList m_dataList;
};

// 项目位置信息类
class MsgPosition : public Msg
{
public:
    MsgPosition(){}
    ~MsgPosition(){}
    void setDataList(vecTbUhomeCommPosiList &dataList);
    vecTbUhomeCommPosiList& getDataList();
private:
    vecTbUhomeCommPosiList m_dataList;
};

// 项目区域信息类
class MsgArea : public Msg
{
public:
    MsgArea(){}
    ~MsgArea(){}
    void setDataList(vecTbUhomeAreaList &dataList);
    vecTbUhomeAreaList& getDataList();
private:
    vecTbUhomeAreaList m_dataList;
};

// 楼栋信息类
class MsgBuild : public Msg
{
public:
    MsgBuild(){}
    ~MsgBuild(){}
    void setDataList(vecTbUhomeBuildList &dataList);
    vecTbUhomeBuildList& getDataList();
private:
    vecTbUhomeBuildList m_dataList;
};

// 单元信息类
class MsgUnit : public Msg
{
public:
    MsgUnit(){}
    ~MsgUnit(){}
    void setDataList(vecTbUhomeBuildUnitList &dataList);
    vecTbUhomeBuildUnitList& getDataList();

private:
    vecTbUhomeBuildUnitList m_dataList;
};

// 房屋信息类
class MsgHouse : public Msg
{
public:
    MsgHouse(){}
    ~MsgHouse(){}
    void setDataList(vecTbUhomeHouseList &dataList);
    vecTbUhomeHouseList& getDataList();

private:
    vecTbUhomeHouseList m_dataList;
};

// 员工信息类
class MsgUser : public Msg
{
public:
    MsgUser(){}
    ~MsgUser(){}
    void setDataList(vecTbUhomeAdminUserList &dataList);
    vecTbUhomeAdminUserList& getDataList();
private:
    vecTbUhomeAdminUserList m_dataList;
};

// 客户信息类
class MsgCustomer : public Msg
{
public:
    MsgCustomer(){}
    ~MsgCustomer(){}
    void setDataList(vecCustomerList &dataList);
    vecCustomerList& getDataList();
private:
    vecCustomerList m_dataList;
};

// 客户与房屋关系类
class MsgRelation : public Msg
{
public:
    MsgRelation(){}
    ~MsgRelation(){}
    void setDataList(vecCustHouseList &dataList);
    vecCustHouseList& getDataList();
private:
    vecCustHouseList m_dataList;
};

// 车场信息类
class MsgCarParking : public Msg
{
public:
    MsgCarParking(){}
    ~MsgCarParking(){}
    void setDataList(vecParkingPlaceInfList &dataList);
    vecParkingPlaceInfList& getDataList();
private:
    vecParkingPlaceInfList m_dataList;
};

// 设备设施类
class MsgEquipment : public Msg
{
public:
    MsgEquipment(){}
    ~MsgEquipment(){}
    void setDataList(vecEquipMentInfoList &dataList);
    vecEquipMentInfoList& getDataList();
private:
    vecEquipMentInfoList m_dataList;
};

// 项目和组织关系类
class MsgOrgComRel : public Msg
{
public:
    MsgOrgComRel(){}
    ~MsgOrgComRel(){}
    void setDataList(vecOrganComRelList &dataList);
    vecOrganComRelList& getDataList();
private:
    vecOrganComRelList m_dataList;
};

// 自定义区域信息类
class MsgCustAreaRel : public Msg
{
public:
    MsgCustAreaRel(){}
    ~MsgCustAreaRel(){}
    void setDataList(vecOrganAreaRelList &dataList);
    vecOrganAreaRelList& getDataList();
private:
    vecOrganAreaRelList m_dataList;
};

// 车位信息类
class MsgCarPlace : public Msg
{
public:
    MsgCarPlace(){}
    ~MsgCarPlace(){}
    void setDataList(vecParkingTabList &dataList);
    vecParkingTabList& getDataList();
private:
    vecParkingTabList m_dataList;
};

// 客户房屋车位关系表类
class MsgCustCarRel : public Msg
{
public:
    MsgCustCarRel(){}
    ~MsgCustCarRel(){}
    void setDataList(vecCustCarRelList &dataList);
    vecCustCarRelList& getDataList();
private:
    vecCustCarRelList m_dataList;
};

// 职位信息表类
class MsgJobTitle : public Msg
{
public:
    MsgJobTitle(){}
    ~MsgJobTitle(){}
    void setDataList(vecJobTitleList &dataList);
    vecJobTitleList& getDataList();
private:
    vecJobTitleList m_DataList;
};

// TODO 用户信息
// 道闸信息
class MsgParkingEquipment : public Msg
{
public:
    MsgParkingEquipment(){}
    ~MsgParkingEquipment(){}
    void setDataList(vecParkingEquipmentList &dataList);
    vecParkingEquipmentList& getDataList();
private:
    vecParkingEquipmentList m_DataList;
};

// 道闸与月卡授权
class MsgParkingEquipAuth : public Msg
{
public:
    MsgParkingEquipAuth() {}
    ~MsgParkingEquipAuth() {}
    void setDataList(vecParkingEquipAuthList &dataList);
    vecParkingEquipAuthList& getDataList();
private:
    vecParkingEquipAuthList m_DataList;
};

// 业主停车卡关系
class MsgBillOwnerParkingCardRel : public Msg
{
public:
    MsgBillOwnerParkingCardRel() {}
    ~MsgBillOwnerParkingCardRel() {}
    void setDataList(vecBillOwnerParkingCardRelList &dataList);
    vecBillOwnerParkingCardRelList& getDataList();
private:
    vecBillOwnerParkingCardRelList m_DataList;
};

// 月卡定义信息
class MsgBillParkingCardDef : public Msg
{
public:
    MsgBillParkingCardDef() {}
    ~MsgBillParkingCardDef() {}
    void setDataList(vecBillParkingCardDefList &dataList);
    vecBillParkingCardDefList& getDataList();
private:
    vecBillParkingCardDefList m_DataList;
};

// 设备类型信息
class MsgTbUhomeEquipment : public Msg
{
public:
    MsgTbUhomeEquipment() {}
    ~MsgTbUhomeEquipment() {}
    void setDataList(vecTbUhomeEquipmentList &dataList);
    vecTbUhomeEquipmentList& getDataList();
private:
    vecTbUhomeEquipmentList m_DataList;
};

// 设备属性
class MsgTbUhomeEquipmentAttr : public Msg
{
public:
    MsgTbUhomeEquipmentAttr() {}
    ~MsgTbUhomeEquipmentAttr() {}
    void setDataList(vecTbUhomeEquipmentAttrList &dataList);
    vecTbUhomeEquipmentAttrList& getDataList();
private:
    vecTbUhomeEquipmentAttrList m_DataList;
};

// 设备属性值
class MsgTbUhomeEquipmentAttrVal : public Msg
{
public:
    MsgTbUhomeEquipmentAttrVal() {}
    ~MsgTbUhomeEquipmentAttrVal() {}
    void setDataList(vecTbUhomeEquipmentAttrValList &dataList);
    vecTbUhomeEquipmentAttrValList& getDataList();
private:
    vecTbUhomeEquipmentAttrValList m_DataList;
};

// 设备实例信息
class MsgTbUhomeEquipmentInst : public Msg
{
public:
    MsgTbUhomeEquipmentInst() {}
    ~MsgTbUhomeEquipmentInst() {}
    void setDataList(vecTbUhomeEquipmentInstList &dataList);
    vecTbUhomeEquipmentInstList& getDataList();
private:
    vecTbUhomeEquipmentInstList m_DataList;
};

// 设备实例属性
class MsgTbUhomeEquipmentInstAttr : public Msg
{
public:
    MsgTbUhomeEquipmentInstAttr() {}
    ~MsgTbUhomeEquipmentInstAttr() {}
    void setDataList(vecTbUhomeEquipmentInstAttrList &dataList);
    vecTbUhomeEquipmentInstAttrList& getDataList();
private:
    vecTbUhomeEquipmentInstAttrList m_DataList;
};

// 设备实例关系信息
class MsgEquipmentInstRel : public Msg
{
public:
    MsgEquipmentInstRel() {}
    ~MsgEquipmentInstRel() {}
    void setDataList(vecEquipmentInstRelList &dataList);
    vecEquipmentInstRelList& getDataList();
private:
    vecEquipmentInstRelList m_DataList;
};

// 门禁
class MsgTbUhomeDoor : public Msg
{
public:
    MsgTbUhomeDoor() {}
    ~MsgTbUhomeDoor() {}
    void setDataList(vecTbUhomeDoorList &dataList);
    vecTbUhomeDoorList& getDataList();
private:
    vecTbUhomeDoorList m_DataList;
};

// 门禁授权
class MsgTbUhomeUserAccess : public Msg
{
public:
    MsgTbUhomeUserAccess() {}
    ~MsgTbUhomeUserAccess() {}
    void setDataList(vecTbUhomeUserAccessList &dataList);
    vecTbUhomeUserAccessList& getDataList();
private:
    vecTbUhomeUserAccessList m_DataList;
};

// 管家与区域关系
class MsgTbUhomeUserAreaRel : public Msg
{
public:
    MsgTbUhomeUserAreaRel(){}
    ~MsgTbUhomeUserAreaRel(){}
    void setDataList(vecTbUhomeUserAreaRelList &dataList);
    vecTbUhomeUserAreaRelList& getDataList();
private:
    vecTbUhomeUserAreaRelList m_DataList;
    
};
// 车辆信息
class MsgTbUhomeCarInfo : public Msg
{
public:
    MsgTbUhomeCarInfo() {}
    ~MsgTbUhomeCarInfo() {}
    void setDataList(vecTbUhomeCarInfoList &dataList);
    vecTbUhomeCarInfoList& getDataList();
private:
    vecTbUhomeCarInfoList m_DataList;
};


// TODO 客户与电梯门禁关系
// TODO 员工与电梯关系
// TODO 员工与门禁关系
// 车场区域信息
class MsgTbUhomePlaceArea : public Msg
{
public:
    MsgTbUhomePlaceArea() {}
    ~MsgTbUhomePlaceArea() {}
    void setDataList(vecTbUhomePlaceAreaList &dataList);
    vecTbUhomePlaceAreaList& getDataList();
private:
    vecTbUhomePlaceAreaList m_DataList;
};
// 车道信息
class MsgParkingLane : public Msg
{
public:
    MsgParkingLane() {}
    ~MsgParkingLane() {}
    void setDataList(vecParkingLaneList &dataList);
    vecParkingLaneList& getDataList();
private:
    vecParkingLaneList m_DataList;
};
// 出入口信息
class MsgParkingDoor : public Msg
{
public:
    MsgParkingDoor() {}
    ~MsgParkingDoor() {}
    void setDataList(vecParkingDoorList &dataList);
    vecParkingDoorList& getDataList();
private:
    vecParkingDoorList m_DataList;
};
// 设备属性与属性值关系表
class MsgTbUhomeEquipmentAttrValRel : public Msg
{
public:
    MsgTbUhomeEquipmentAttrValRel() {}
    ~MsgTbUhomeEquipmentAttrValRel() {}
    void setDataList(vecTbUhomeEquipmentAttrValRelList &dataList);
    vecTbUhomeEquipmentAttrValRelList& getDataList();
private:
    vecTbUhomeEquipmentAttrValRelList m_DataList;
};
// 设备与属性关系表
class MsgTbUhomeEquipmentAttrRel : public Msg
{
public:
    MsgTbUhomeEquipmentAttrRel() {}
    ~MsgTbUhomeEquipmentAttrRel() {}
    void setDataList(vecTbUhomeEquipmentAttrRelList &dataList);
    vecTbUhomeEquipmentAttrRelList& getDataList();
private:
    vecTbUhomeEquipmentAttrRelList m_DataList;
};
// 停车卡
class MsgBillParkingCard : public Msg
{
public:
    MsgBillParkingCard(){}
    ~MsgBillParkingCard(){}
    void setDataList(vecBillParkingCardList &dataList);
    vecBillParkingCardList& getDataList();
private:
    vecBillParkingCardList m_DataList;
};
// 卡授权信息
class MsgParkingCardTypeAuth : public Msg
{
public:
    MsgParkingCardTypeAuth(){}
    ~MsgParkingCardTypeAuth(){}
    void setDataList(vecParkingCardTypeAuthList &dataList);
    vecParkingCardTypeAuthList& getDataList();
private:
    vecParkingCardTypeAuthList m_DataList;
};
// 岗亭信息
class MsgParkingSentry : public Msg
{
public:
    MsgParkingSentry(){}
    ~MsgParkingSentry(){}
    void setDataList(vecParkingSentryList &dataList);
    vecParkingSentryList& getDataList();
private:
    vecParkingSentryList m_DataList;
};
// 设备数据采集明细属性
class MsgEquipTemplateAttr : public Msg
{
public:
    MsgEquipTemplateAttr(){}
    ~MsgEquipTemplateAttr(){}
    void setDataList(vecEquipmentDtTemplateDetailAttrList &dataList);
    vecEquipmentDtTemplateDetailAttrList& getDataList();
private:
    vecEquipmentDtTemplateDetailAttrList m_DataList;
};
// 设备阀值采集明细属性
class MsgEquipThresholdAttr : public Msg
{
public:
    MsgEquipThresholdAttr(){}
    ~MsgEquipThresholdAttr(){}
    void setDataList(vecEquipmentThresHoldAttrList &dataList);
    vecEquipmentThresHoldAttrList& getDataList();
private:
    vecEquipmentThresHoldAttrList m_DataList;
};
// 月卡类型车位关系
class MsgCardTypeParkingRel : public Msg
{
public:
    MsgCardTypeParkingRel(){}
    ~MsgCardTypeParkingRel(){}
    void setDataList(vecCardTypeParkingRelList &dataList);
    vecCardTypeParkingRelList& getDataList();
private:
    vecCardTypeParkingRelList m_DataList;
};
// 楼层表
class MsgTbUhomeFloor : public Msg
{
public:
    MsgTbUhomeFloor(){}
    ~MsgTbUhomeFloor(){}
    void setDataList(vecStuTbUhomeFloorList &dataList);
    vecStuTbUhomeFloorList& getDataList();
private:
    vecStuTbUhomeFloorList m_DataList;
};
// 租赁逻辑资源表
class MsgResLease : public Msg
{
public:
    MsgResLease(){}
    ~MsgResLease(){}
    void setDataList(vecStuResLeaseList &dataList);
    vecStuResLeaseList& getDataList();
private:
    vecStuResLeaseList m_DataList;
};

// 账目信息
class MsgAcctItemType : public Msg
{
public:
    MsgAcctItemType(){}
    ~MsgAcctItemType(){}
    void setDataList(vecAcctItemTypeList &dataList);
    vecAcctItemTypeList& getDataList();
private:
    vecAcctItemTypeList m_DataList;
};

// 费用科目组信息
class MsgFeeGroupType : public Msg
{
public:
    MsgFeeGroupType(){}
    ~MsgFeeGroupType(){}
    void setDataList(vecFeeGroupTypeList &dataList);
    vecFeeGroupTypeList& getDataList();
private:
    vecFeeGroupTypeList m_DataList;
};

// 费用科目
class MsgFeeItemType : public Msg
{
public:
    MsgFeeItemType(){}
    ~MsgFeeItemType(){}
    void setDataList(vecFeeItemTypeList &dataList);
    vecFeeItemTypeList& getDataList();
private:
    vecFeeItemTypeList m_DataList;
};

// 账目类型与费用科目关系表
class MsgBillAcctFeeItem : public Msg
{
public:
    MsgBillAcctFeeItem(){}
    ~MsgBillAcctFeeItem(){}
    void setDataList(vecBillAcctFeeItemList &dataList);
    vecBillAcctFeeItemList& getDataList();
private:
    vecBillAcctFeeItemList m_DataList;
};

// 省市区字典表
class MsgTbUhomeRegion : public Msg
{
public:
    MsgTbUhomeRegion(){}
    ~MsgTbUhomeRegion(){}
    void setDataList(vecTbUhomeRegionList &dataList);
    vecTbUhomeRegionList& getDataList();
private:
    vecTbUhomeRegionList m_DataList;
};

// 黑白名单
class MsgPersonBlackWhite : public Msg
{
public:
    MsgPersonBlackWhite(){}
    ~MsgPersonBlackWhite(){}
    void setDataList(vecPersonBlackWhiteList &dataList);
    vecPersonBlackWhiteList& getDataList();
private:
    vecPersonBlackWhiteList m_DataList;
};

// 土地
class MsgBlank : public Msg
{
public:
    MsgBlank(){}
    ~MsgBlank(){}
    void setDataList(vecBlankList &dataList);
    vecBlankList& getDataList();
private:
    vecBlankList m_DataList;
};

// 公共区域
class MsgPubArea : public Msg
{
public:
    MsgPubArea(){}
    ~MsgPubArea(){}
    void setDataList(vecPubAreaList &dataList);
    vecPubAreaList& getDataList();
private:
    vecPubAreaList m_DataList;
};

// 场地资源
class MsgField : public Msg
{
public:
    MsgField(){}
    ~MsgField(){}
    void setDataList(vecFieldList &dataList);
    vecFieldList& getDataList();
private:
    vecFieldList m_DataList;
};

// 广告位资源
class MsgBillboard : public Msg
{
public:
    MsgBillboard(){}
    ~MsgBillboard(){}
    void setDataList(vecBillboardList &dataList);
    vecBillboardList& getDataList();
private:
    vecBillboardList m_DataList;
};

class MsgDoorAdminUserAccess : public Msg
{
public:
	MsgDoorAdminUserAccess(){}
	~MsgDoorAdminUserAccess(){}
	void setDataList(vecDoorAdminUserAccessTabList &dataList){m_DataList.swap(dataList);}
	vecDoorAdminUserAccessTabList& getDataList(){ return m_DataList;}
private:
	vecDoorAdminUserAccessTabList m_DataList;
};

class MsgDoorUserAccessFull : public Msg
{
public:
	MsgDoorUserAccessFull(){}
	~MsgDoorUserAccessFull(){}
	void setDataList(vecDoorUserAccessFullTabList &dataList){m_DataList.swap(dataList);}
	vecDoorUserAccessFullTabList& getDataList(){ return m_DataList;}
private:
	vecDoorUserAccessFullTabList m_DataList;
};

class MsgCustVisitLog : public Msg
{
public:
	MsgCustVisitLog(){}
	~MsgCustVisitLog(){}
	void setDataList(vecstCustVisitLogTabList &dataList){m_DataList.swap(dataList);}
	vecstCustVisitLogTabList& getDataList(){ return m_DataList;}
private:
	vecstCustVisitLogTabList m_DataList;
};

// 岗位信息
class MsgPost : public Msg
{
public:
    MsgPost(){}
    ~MsgPost(){}
    void setDataList(vecPostList &dataList);
    vecPostList& getDataList();
private:
    vecPostList m_DataList;
};

// 人员与岗位关系
class MsgUserPostRel : public Msg
{
public:
    MsgUserPostRel(){}
    ~MsgUserPostRel(){}
    void setDataList(vecUserPostRelList &dataList);
    vecUserPostRelList& getDataList();
private:
    vecUserPostRelList m_DataList;
};

// 设备属性与组织机构关系表
class MsgEquipmentAttrOrganRel : public Msg
{
public:
    MsgEquipmentAttrOrganRel(){}
    ~MsgEquipmentAttrOrganRel(){}
    void setDataList(vecEquipmentAttrOrganRelList &dataList);
    vecEquipmentAttrOrganRelList& getDataList();
private:
    vecEquipmentAttrOrganRelList m_DataList;
};

// 设备类型与组织机构关系
class MsgEquipmentOrganRel : public Msg
{
public:
    MsgEquipmentOrganRel(){}
    ~MsgEquipmentOrganRel(){}
    void setDataList(vecEquipmentOrganRelList &dataList);
    vecEquipmentOrganRelList& getDataList();
private:
    vecEquipmentOrganRelList m_DataList;
};

#endif
