/********************************************
 **  模块名称：DirectPusher.cpp
 **  模块功能:
 **  模块简述: 定向推送
 **  编 写 人: Basic Data Team
 **  日    期: 2019-08-27
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/

#ifndef __DIRECT_PUSHER_H__
#define __DIRECT_PUSHER_H__

#include <stdio.h>
#include <string>
#include "datatypes.h"
#include "MqMsgSend.h"
#include "thread.h"

using namespace std;

class DirectPusher:public CThread
{
    public:
		DirectPusher(SendMsgToMq* sendHandler):m_sendHandler(sendHandler){ start(); }
		~DirectPusher(){ terminate(); }
		//
		void run();
		
	private:
		//
		int pushHandler(const string& baseCode,const string& dataAreaCode,long organId);
		
		//begin
		
		int pushOrgan(const string& baseCode,const string& dataAreaCode,long organId);
		int pushCommunity(const string& baseCode,const string& dataAreaCode,long organId);
		int pushPosition(const string& baseCode,const string& dataAreaCode,long organId);
		int pushArea(const string& baseCode,const string& dataAreaCode,long organId);
		int pushBuild(const string& baseCode,const string& dataAreaCode,long organId);
		int pushUnit(const string& baseCode,const string& dataAreaCode,long organId);
		int pushHouse(const string& baseCode,const string& dataAreaCode,long organId);
		int pushUser(const string& baseCode,const string& dataAreaCode,long organId);
		int pushCust(const string& baseCode,const string& dataAreaCode,long organId);
		int pushRel(const string& baseCode,const string& dataAreaCode,long organId);
		int pushCar(const string& baseCode,const string& dataAreaCode,long organId);
		int pushParkingPlace(const string& baseCode,const string& dataAreaCode,long organId);
		int pushEquip(const string& baseCode,const string& dataAreaCode,long organId);
		int pushCustArea(const string& baseCode,const string& dataAreaCode,long organId);
		int pushCarPlace(const string& baseCode,const string& dataAreaCode,long organId);
		int pushCustCarRel(const string& baseCode,const string& dataAreaCode,long organId);
		int pushJobTitle(const string& baseCode,const string& dataAreaCode,long organId);
		//int pushAppUser(const string& baseCode,const string& dataAreaCode,long organId);
		int pushParkingEquip(const string& baseCode,const string& dataAreaCode,long organId);
		int pushParkingEquipAuth(const string& baseCode,const string& dataAreaCode,long organId);
		int pushParkingCardRel(const string& baseCode,const string& dataAreaCode,long organId);
		int pushParkingCardDef(const string& baseCode,const string& dataAreaCode,long organId);
		int pushEquipType(const string& baseCode,const string& dataAreaCode,long organId);
		int pushEquipAttr(const string& baseCode,const string& dataAreaCode,long organId);
		int pushEquipAttrVal(const string& baseCode,const string& dataAreaCode,long organId);
		int pushEquipInst(const string& baseCode,const string& dataAreaCode,long organId);
		int pushEquipInstAttr(const string& baseCode,const string& dataAreaCode,long organId);
        // 36-设备实例关系信息
        int pushEquipmentInstRel(const string& baseCode,const string& dataAreaCode,long organId);
        // 37-门禁
        int pushTbUhomeDoor(const string& baseCode,const string& dataAreaCode,long organId);
        // 38-门禁授权
        int pushTbUhomeUserAccess(const string& baseCode,const string& dataAreaCode,long organId);
        // 39-管家区域关系
        int pushTbUhomeUserAreaRel(const string& baseCode,const string& dataAreaCode,long organId);
        // 40-车辆信息
        int pushTbUhomeCarInfo(const string& baseCode,const string& dataAreaCode,long organId);
        // 44-车场区域
        int pushTbUhomePlaceArea(const string& baseCode,const string& dataAreaCode,long organId);
        // 45-车道
        int pushParkingLane(const string& baseCode,const string& dataAreaCode,long organId);
        // 46-出入口
        int pushParkingDoor(const string& baseCode,const string& dataAreaCode,long organId);
        // 47-设备属性与属性值关系表
        int pushTbUhomeEquipmentAttrValRel(const string& baseCode,const string& dataAreaCode,long organId);
        // 48-设备与属性关系表
        int pushTbUhomeEquipmentAttrRel(const string& baseCode,const string& dataAreaCode,long organId);
        // 49-停车卡信息
        int pushBillParkingCard(const string& baseCode,const string& dataAreaCode,long organId);
        // 50-卡信息授权
        int pushParkingCardTypeAuth(const string& baseCode,const string& dataAreaCode,long organId);
        // 51-岗亭信息
        int pushParkingSentry(const string& baseCode,const string& dataAreaCode,long organId);
        // 52-设备数据采集明细属性
        int pushEquipmentTemplateAttr(const string& baseCode,const string& dataAreaCode,long organId);
        // 53-设备阔值采集明细属性
        int pushEquipThresholdAttr(const string& baseCode,const string& dataAreaCode,long organId);
        // 54-月卡类型车位关系
        int pushCardTypeParkingRel(const string& baseCode,const string& dataAreaCode,long organId);
        // 55-楼层表
        int pushTBUhomeFloor(const string& baseCode,const string& dataAreaCode,long organId);
        // 56-租赁逻辑资源
        int pushResLease(const string& baseCode,const string& dataAreaCode,long organId);
        // 60-账目信息
        int pushAcctItemType(const string& baseCode,const string& dataAreaCode,long organId);
        // 61-费用科目组信息
        int pushTbUhomeFeeGroupType(const string& baseCode,const string& dataAreaCode,long organId);
        // 62-费用科目
        int pushTbUhomeFeeItemType(const string& baseCode,const string& dataAreaCode,long organId);
        // 63-账目类型与费用科目关系
        int pushBillAcctFeeItem(const string& baseCode,const string& dataAreaCode,long organId);
        // 65-黑白名单
        int pushPersonBlackWhite(const string& baseCode,const string& dataAreaCode,long organId);
		//66-土地资源
		int pushBlank(const string& baseCode,const string& dataAreaCode,long organId);
		//67-公共区域
		int pushPubArea(const string& baseCode,const string& dataAreaCode,long organId);
		//68-场地资源
		int pushField(const string& baseCode,const string& dataAreaCode,long organId);
		//69-广告位
		int pushBillboard(const string& baseCode,const string& dataAreaCode,long organId);
    //
    int pushDoorAdminUserAccess(const string& baseCode,const string& dataAreaCode,long organId);
    //
    int pushDoorUserAccessFull(const string& baseCode,const string& dataAreaCode,long organId);
	//
	int pushCustVisitLog(const string& baseCode,const string& dataAreaCode,long organId);
	int pushPost(const string& baseCode,const string& dataAreaCode,long organId);
	int pushUserPostRel(const string& baseCode,const string& dataAreaCode,long organId);
	// 75-设备属性与组织机构关系表
	int pushEquipmentAttrOrganRel(const string& baseCode,const string& dataAreaCode,long organId);
	// 76-设备类型与组织机构关系
	int pushEquipmentOrganRel(const string& baseCode,const string& dataAreaCode,long organId);
	// 走配置的数据分域
	int pushMDCA(const string& baseCode,const string& dataAreaCode,long organId);
		//end
    private:
		SendMsgToMq *m_sendHandler;
};

#endif//__DIRECT_PUSHER_H__



