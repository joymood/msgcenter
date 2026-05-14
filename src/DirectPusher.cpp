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

#include "DirectPusher.h"
#include "msg_table.h"
#include "servicedb.h"
#include "log.h"
#include "SubscribeAuth.h"
#include "msgPreserver.h"
#include "msg_table.h"
#include "time.h"
#include "publicIt.h"
#include "handler.h"

using namespace std;

void DirectPusher::run()
{
    LOG_INFO("Thread[%lu] run", (unsigned int)pthread_self());
    SubscribeAuth::DirectPushList pushList;
    while(!m_shutdown)
    {
        //LOG_DEBUG("DirectPusher loop");
        SubscribeAuth::getInstance()->getDirectPushList(pushList);
        //LOG_DEBUG("pushList.size=[%d]", pushList.size());
        if (pushList.empty())
        {
            sleep(60);
            continue;
        }
        
        long currTime = time(NULL);
        for (int i = 0; i < pushList.size(); ++i)
        {
            LOG_DEBUG("index=[%d] pushTime=[%ld] currTime=[%ld]", i,pushList[i].pushTime,currTime);
            if (pushList[i].pushTime <= currTime)
            {
                if (SYS_ERR_SUCCESS == pushHandler(pushList[i].baseCode,pushList[i].areaCode,pushList[i].organId))
                {
                    SubscribeAuth::getInstance()->removeDirectPushInfoById(pushList[i].subscribeId);   

                    int iRet = MsgPreserver::getInstance()->updateDirectPushInfo(pushList[i].subscribeId, 0, time(NULL));
                    if (SYS_ERR_SUCCESS != iRet)
                    {
                        LOG_ERROR("update direct push info fail");
                    }
                }
				else
				{
					//1.不能识别的数据分域直接不处理(如业务数据下发的数据分域); 
					//2.本次处理不成功,直接丢弃，下次变更再重新触发
					SubscribeAuth::getInstance()->removeDirectPushInfoById(pushList[i].subscribeId);
					LOG_ERROR("push info fail subscribeId=[%ld] baseCode=[%s] areaCode=[%s]",pushList[i].subscribeId,pushList[i].baseCode.c_str(), pushList[i].areaCode.c_str());
				}

				sleep(1);
            }
        }    

		sleep(60);
    }
    LOG_INFO("Thread[%lu] exit", (unsigned int)pthread_self());
}

int DirectPusher::pushHandler(const string& baseCode,const string& dataAreaCode,long organId)
{
    LOG_INFO("baseCode=[%s] dataAreaCode=[%s] organId=[%ld]", baseCode.c_str(), dataAreaCode.c_str(),organId);
    if (0 == dataAreaCode.compare(DATA_AREA_ORGAN))
    {
        return pushOrgan(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_COMMUNITY))
    {
        return pushCommunity(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_POSITION))
    {
        return pushPosition(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_AREA))
    {
        return pushArea(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_BUILD))
    {
        return pushBuild(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_UNIT))
    {
        return pushUnit(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_HOUSE))
    {
        return pushHouse(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_USER))
    {
        return pushUser(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_CUST))
    {
        return pushCust(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_REL))
    {
        return pushRel(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_CAR))
    {
		return pushParkingPlace(baseCode,dataAreaCode,organId);
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_CARPLACE))
    {
        return pushCarPlace(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_CUSTCAR_REL))
    {
        return pushCustCarRel(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_JOBTITLE))
    {
        return pushJobTitle(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_EQUIP))
    {
        return pushParkingEquip(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_EQUIP_AUTH))
    {
        return pushParkingEquipAuth(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_CARD_REL))
    {
        return pushParkingCardRel(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_CARD_DEF))
    {
        return pushParkingCardDef(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_TYPE))
    {
        return pushEquipType(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_ATTR))
    {
        return pushEquipAttr(baseCode,dataAreaCode,organId);    
    }    
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_ATTR_VAL))
    {
        return pushEquipAttrVal(baseCode,dataAreaCode,organId);    
    }    
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_INST))
    {
        return pushEquipInst(baseCode,dataAreaCode,organId);    
    }    
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_INST_ATTR))
    {
        return pushEquipInstAttr(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_INST_REL))
    {
        return pushEquipmentInstRel(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_DOOR))
    {
        return pushTbUhomeDoor(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_DOOR_AUTH))
    {
        return pushTbUhomeUserAccess(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_USERAREA_REL))
    {
        return pushTbUhomeUserAreaRel(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_CAR_INF))
    {
        return pushTbUhomeCarInfo(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PLACE_AREA))
    {
        return pushTbUhomePlaceArea(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_LANE))
    {
        return pushParkingLane(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_DOOR))
    {
        return pushParkingDoor(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_ATTR_VAL_REL))
    {
        return pushTbUhomeEquipmentAttrValRel(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_ATTR_REL))
    {
        return pushTbUhomeEquipmentAttrRel(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_CARD))
    {
        return pushBillParkingCard(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_CARD_TYPE_AUTH))
    {
        return pushParkingCardTypeAuth(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PARKING_SENTRY))
    {
        return pushParkingSentry(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_TEMPLATE_ATTR))
    {
        return pushEquipmentTemplateAttr(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_EQUIP_THRESHOLD_ATTR))
    {
        return pushEquipThresholdAttr(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_CARD_TYPE_PARKING_REL))
    {
        return pushCardTypeParkingRel(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_FLOOR))
    {
        return pushTBUhomeFloor(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_RES_LEASE))
    {
        return pushResLease(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_ACCT_ITEM_TYPE))
    {
        return pushAcctItemType(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_FEE_GROUP_TYPE))
    {
        return pushTbUhomeFeeGroupType(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_FEE_ITEM_TYPE))
    {
        return pushTbUhomeFeeItemType(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_BILL_ACCT_FEE_ITEM))
    {
        return pushBillAcctFeeItem(baseCode,dataAreaCode,organId);    
    }
    else if (0 == dataAreaCode.compare(DATA_AREA_PERSON_BLACK_WHITE))
    {
        return pushPersonBlackWhite(baseCode,dataAreaCode,organId);    
    }
	else if (0 == dataAreaCode.compare(DATA_AREA_BLANK))
    {
        return pushBlank(baseCode,dataAreaCode,organId);    
    }
	else if (0 == dataAreaCode.compare(DATA_AREA_PUBAREA))
    {
        return pushPubArea(baseCode,dataAreaCode,organId);    
    }
	else if (0 == dataAreaCode.compare(DATA_AREA_FIELD))
    {
        return pushField(baseCode,dataAreaCode,organId);    
    }
	else if (0 == dataAreaCode.compare(DATA_AREA_BILLBOARD))
    {
        return pushBillboard(baseCode,dataAreaCode,organId);    
    }
	else if (0 == dataAreaCode.compare(DATA_AREA_DOOR_ADMINUSER_ACCESS))
	{
		return pushDoorAdminUserAccess(baseCode,dataAreaCode,organId);
	}
	else if (0 == dataAreaCode.compare(DATA_AREA_DOOR_USER_ACCESS_FULL))
	{
		return pushDoorUserAccessFull(baseCode,dataAreaCode,organId);
	}
	else if (0 == dataAreaCode.compare(DATA_AREA_CUST_VISIT_LOG))
	{
		return pushCustVisitLog(baseCode,dataAreaCode,organId);
	}
	else if (0 == dataAreaCode.compare(DATA_AREA_POST))
	{
		return pushPost(baseCode,dataAreaCode,organId);
	}
	else if (0 == dataAreaCode.compare(DATA_AREA_USER_POST_REL))
	{
		return pushUserPostRel(baseCode,dataAreaCode,organId);
	}
	else if (0 == dataAreaCode.compare(DATA_AREA_EQUIPMENT_ATTR_ORGAN_REL))
	{
		return pushEquipmentAttrOrganRel(baseCode,dataAreaCode,organId);
	}
	else if (0 == dataAreaCode.compare(DATA_AREA_EQUIPMENT_ORGAN_REL))
	{
		return pushEquipmentOrganRel(baseCode,dataAreaCode,organId);
	}
	else if(SubscribeAuth::getInstance()->checkMDCALock(dataAreaCode))
	{
		return pushMDCA(baseCode,dataAreaCode,organId);
	}		
    else
    {
        LOG_ERROR("Unrecognize areacode=[%s]", dataAreaCode.c_str());
    }
    return SYS_ERR_FAILED;
}

int DirectPusher::pushOrgan(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecOrganList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getOrganBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgOrgan *sendMsg = new MsgOrgan();
	    sendMsg->setCmdID(ORGAN_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_ORGAN);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}


int DirectPusher::pushCommunity(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeCommList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getCommunityBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgCommunity *sendMsg = new MsgCommunity();
	    sendMsg->setCmdID(COMMUNITY_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_COMMUNITY);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
	
}

int DirectPusher::pushPosition(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeCommPosiList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getPositionBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgPosition *sendMsg = new MsgPosition();
	    sendMsg->setCmdID(POSITION_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_POSITION);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
	
}

int DirectPusher::pushArea(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeAreaList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getAreaBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgArea *sendMsg = new MsgArea();
	    sendMsg->setCmdID(AREA_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_AREA);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
	
}

int DirectPusher::pushBuild(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeBuildList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getBuildBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgBuild *sendMsg = new MsgBuild();
	    sendMsg->setCmdID(BUILD_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_BUILD);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushUnit(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeBuildUnitList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getUnitBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgUnit *sendMsg = new MsgUnit();
	    sendMsg->setCmdID(UNIT_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_UNIT);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushHouse(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeHouseList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getHouseBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgHouse *sendMsg = new MsgHouse();
	    sendMsg->setCmdID(HOUSE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_HOUSE);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushUser(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeAdminUserList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getUserBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgUser *sendMsg = new MsgUser();
	    sendMsg->setCmdID(USER_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_USER);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushCust(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecCustomerList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getCustBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgCustomer *sendMsg = new MsgCustomer();
	    sendMsg->setCmdID(CUSTOMER_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_CUSTOMER);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushRel(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecCustHouseList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getRelBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgRelation *sendMsg = new MsgRelation();
	    sendMsg->setCmdID(RELATION_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_RELATION);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushCar(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeCarInfoList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getCarBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgTbUhomeCarInfo *sendMsg = new MsgTbUhomeCarInfo();
	    sendMsg->setCmdID(CAR_INF_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_CAR_INF);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushParkingPlace(const string &baseCode, const string &dataAreaCode, long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
	vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
	if (!bSucc || idList.empty())
	{
		LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
		return iRet;
	}

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vecParkingPlaceInfList dataList;
	servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();

		iRet = sdb.getParkingPlaceBatch(DB_NUM0,cursor,max,idList,dataList);
		if (SYS_ERR_SUCCESS != iRet)
		{
			LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
			return iRet;
		}

		if(dataList.empty())
		{
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;

		// 组装组织机构信息
		MsgCarParking *sendMsg = new MsgCarParking();
		sendMsg->setCmdID(CARPARK_ADD);
		sendMsg->setDataList(dataList);
		sendMsg->setDataArea(dataAreaCode);
		sendMsg->setChgType(CHANGE_TYPE_ADD);
		sendMsg->setKeyId(KEY_CARPARK);

		// 插入到内部发送队列中
		//发送消息
		iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
		delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
	return SYS_ERR_SUCCESS;
}

int DirectPusher::pushEquip(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecEquipMentInfoList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgEquipment *sendMsg = new MsgEquipment();
	    sendMsg->setCmdID(EQUIP_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIPMENT);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushCustArea(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecOrganAreaRelList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getCustAreaBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgCustAreaRel *sendMsg = new MsgCustAreaRel();
	    sendMsg->setCmdID(CUSTAREA_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_CUSTAREA);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushCarPlace(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecParkingTabList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getCarPlaceBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgCarPlace *sendMsg = new MsgCarPlace();
	    sendMsg->setCmdID(CARPLACE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_CARPLACE);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushCustCarRel(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vector<long> retList;
    vecCustCarRelList dataList;
    servicedb sdb(DB_NUM0, false);

	iRet = sdb.getCustHouseRelIdsByCommunityIds(DB_NUM0,idList,retList);
	if (SYS_ERR_SUCCESS != iRet || retList.empty())
	{
		LOG_ERROR("get retList fail iRet=[%d] retList.size=[%d]",iRet,retList.size());
		return iRet;
	}

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getCustCarRelBatch(DB_NUM0,cursor,max,retList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgCustCarRel *sendMsg = new MsgCustCarRel();
	    sendMsg->setCmdID(CUSTCAR_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_CUSTCAR_REL);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushJobTitle(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecJobTitleList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getJobTitleBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgJobTitle *sendMsg = new MsgJobTitle();
	    sendMsg->setCmdID(JOBTITLE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_JOBTITLE);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

//暂时保留
//int DirectPusher::pushAppUser(const string& baseCode,const string& dataAreaCode)
//{	
//    return SYS_ERR_SUCCESS;
//}

int DirectPusher::pushParkingEquip(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecParkingEquipmentList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getParkingEquipBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgParkingEquipment *sendMsg = new MsgParkingEquipment();
	    sendMsg->setCmdID(PARKING_EQUIP_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_EQUIP);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushParkingEquipAuth(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecParkingEquipAuthList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getParkingEquipAuthBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgParkingEquipAuth *sendMsg = new MsgParkingEquipAuth();
	    sendMsg->setCmdID(PARKING_EQUIP_AUTH_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_EQUIP_AUTH);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushParkingCardRel(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecBillOwnerParkingCardRelList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getParkingCardRelBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgBillOwnerParkingCardRel *sendMsg = new MsgBillOwnerParkingCardRel();
	    sendMsg->setCmdID(PARKING_CARD_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_CARD_REL);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushParkingCardDef(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecBillParkingCardDefList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getParkingCardDefBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgBillParkingCardDef *sendMsg = new MsgBillParkingCardDef();
	    sendMsg->setCmdID(PARKING_CARD_DEF_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_CARD_DEF);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushEquipType(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeEquipmentList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipTypeBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgTbUhomeEquipment *sendMsg = new MsgTbUhomeEquipment();
	    sendMsg->setCmdID(EQUIP_TYPE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_TYPE);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushEquipAttr(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeEquipmentAttrList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipAttrBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgTbUhomeEquipmentAttr *sendMsg = new MsgTbUhomeEquipmentAttr();
	    sendMsg->setCmdID(EQUIP_ATTR_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_ATTR);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

//tb_uhome_equipment_attr_val 全量推送
int DirectPusher::pushEquipAttrVal(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	//bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,idList);
    //if (!bSucc || idList.empty())
    //{
    //    LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
    //    return iRet;
    //}

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeEquipmentAttrValList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipAttrValBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgTbUhomeEquipmentAttrVal *sendMsg = new MsgTbUhomeEquipmentAttrVal();
	    sendMsg->setCmdID(EQUIP_ATTR_VAL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_ATTR_VAL);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushEquipInst(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeEquipmentInstList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipInstBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgTbUhomeEquipmentInst *sendMsg = new MsgTbUhomeEquipmentInst();
	    sendMsg->setCmdID(EQUIP_INST_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_INST);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

int DirectPusher::pushEquipInstAttr(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeEquipmentInstAttrList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipInstAttrBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			//本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    // 组装组织机构信息
	    MsgTbUhomeEquipmentInstAttr *sendMsg = new MsgTbUhomeEquipmentInstAttr();
	    sendMsg->setCmdID(EQUIP_INST_ATTR_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_INST_ATTR);

	    // 插入到内部发送队列中
	    //发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;

}

// 36-设备实例关系信息
int DirectPusher::pushEquipmentInstRel(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecEquipmentInstRelList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipmentInstRelBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgEquipmentInstRel *sendMsg = new MsgEquipmentInstRel();
	    sendMsg->setCmdID(EQUIP_INST_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_INST_REL);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 37-门禁
int DirectPusher::pushTbUhomeDoor(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeDoorList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getTbUhomeDoorBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgTbUhomeDoor *sendMsg = new MsgTbUhomeDoor();
	    sendMsg->setCmdID(DOOR_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_DOOR);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;    
}

// 38-门禁授权
int DirectPusher::pushTbUhomeUserAccess(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeUserAccessList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getTbUhomeUserAccessBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgTbUhomeUserAccess *sendMsg = new MsgTbUhomeUserAccess();
	    sendMsg->setCmdID(DOOR_AUTH_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_DOOR_AUTH);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 39-管家区域关系
int DirectPusher::pushTbUhomeUserAreaRel(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vector<long> retList;
    vecTbUhomeUserAreaRelList dataList;
    servicedb sdb(DB_NUM0, false);

	iRet = sdb.getAreaIdsByCommunityIds(DB_NUM0,idList,retList);
	if (SYS_ERR_SUCCESS != iRet || retList.empty())
	{
		LOG_ERROR("get retList fail iRet=[%d] retList.size=[%d]",iRet,retList.size());
		return iRet;
	}

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getTbUhomeUserAreaRelBatch(DB_NUM0,cursor,max,retList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgTbUhomeUserAreaRel *sendMsg = new MsgTbUhomeUserAreaRel();
	    sendMsg->setCmdID(USERAREA_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_USERAREA_REL);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 40-车辆信息
int DirectPusher::pushTbUhomeCarInfo(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeCarInfoList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getTbUhomeCarInfoBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgTbUhomeCarInfo *sendMsg = new MsgTbUhomeCarInfo();
	    sendMsg->setCmdID(CAR_INF_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_CAR_INF);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 44-车场区域
int DirectPusher::pushTbUhomePlaceArea(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }
    
	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vector<long> retList;
    vecTbUhomePlaceAreaList dataList;
    servicedb sdb(DB_NUM0, false);

	iRet = sdb.getPlaceIdsByCommunityIds(DB_NUM0,idList,retList);
	if (SYS_ERR_SUCCESS != iRet || retList.empty())
	{
		LOG_ERROR("get retList fail iRet=[%d] retList.size=[%d]",iRet,retList.size());
		return iRet;
	}
	
	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getTbUhomePlaceAreaBatch(DB_NUM0,cursor,max,retList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgTbUhomePlaceArea *sendMsg = new MsgTbUhomePlaceArea();
	    sendMsg->setCmdID(PLACE_AREA_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PLACE_AREA);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 45-车道
int DirectPusher::pushParkingLane(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecParkingLaneList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getParkingLaneBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgParkingLane *sendMsg = new MsgParkingLane();
	    sendMsg->setCmdID(PARKING_LANE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_LANE);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 46-出入口
int DirectPusher::pushParkingDoor(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecParkingDoorList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getParkingDoorBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgParkingDoor *sendMsg = new MsgParkingDoor();
	    sendMsg->setCmdID(PARKING_DOOR_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_DOOR);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 47-设备属性与属性值关系表
int DirectPusher::pushTbUhomeEquipmentAttrValRel(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeEquipmentAttrValRelList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getTbUhomeEquipmentAttrValRel(DB_NUM0,cursor,max,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgTbUhomeEquipmentAttrValRel *sendMsg = new MsgTbUhomeEquipmentAttrValRel();
	    sendMsg->setCmdID(EQUIP_ATTR_VAL_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_ATTR_VAL_REL);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 48-设备与属性关系表
int DirectPusher::pushTbUhomeEquipmentAttrRel(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    
	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecTbUhomeEquipmentAttrRelList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getTbUhomeEquipmentAttrRelBatch(DB_NUM0,cursor,max,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgTbUhomeEquipmentAttrRel *sendMsg = new MsgTbUhomeEquipmentAttrRel();
	    sendMsg->setCmdID(EQUIP_ATTR_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_ATTR_REL);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 49-停车卡信息
int DirectPusher::pushBillParkingCard(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecBillParkingCardList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getBillParkingCardBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgBillParkingCard *sendMsg = new MsgBillParkingCard();
	    sendMsg->setCmdID(PARKING_CARD_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_CARD);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 50-卡信息授权
int DirectPusher::pushParkingCardTypeAuth(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecParkingCardTypeAuthList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getParkingCardTypeAuthBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgParkingCardTypeAuth *sendMsg = new MsgParkingCardTypeAuth();
	    sendMsg->setCmdID(PARKING_CARD_TYPE_AUTH_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_CARD_TYPE_AUTH);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 51-岗亭信息
int DirectPusher::pushParkingSentry(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecParkingSentryList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getParkingSentryBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgParkingSentry *sendMsg = new MsgParkingSentry();
	    sendMsg->setCmdID(PARKING_SENTRY_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PARKING_SENTRY);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 52-设备数据采集明细属性
int DirectPusher::pushEquipmentTemplateAttr(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecEquipmentDtTemplateDetailAttrList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipmentTemplateAttrBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgEquipTemplateAttr *sendMsg = new MsgEquipTemplateAttr();
	    sendMsg->setCmdID(EQUIP_TEMPLATE_ATTR_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_TEMPLATE_ATTR);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 53-设备阔值采集明细属性
int DirectPusher::pushEquipThresholdAttr(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecEquipmentThresHoldAttrList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipThresholdAttrBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgEquipThresholdAttr *sendMsg = new MsgEquipThresholdAttr();
	    sendMsg->setCmdID(EQUIP_THRESHOLD_ATTR_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIP_THRESHOLD_ATTR);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 54-月卡类型车位关系
int DirectPusher::pushCardTypeParkingRel(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecCardTypeParkingRelList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getCardTypeParkingRelBatch(DB_NUM0,cursor,max,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgCardTypeParkingRel *sendMsg = new MsgCardTypeParkingRel();
	    sendMsg->setCmdID(CARD_TYPE_PARKING_TYPE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_CARD_TYPE_PARKING_REL);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 55-楼层表
int DirectPusher::pushTBUhomeFloor(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecStuTbUhomeFloorList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getTBUhomeFloorBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgTbUhomeFloor *sendMsg = new MsgTbUhomeFloor();
	    sendMsg->setCmdID(FLOOR_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_FLOOR);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 56-租赁逻辑资源表
int DirectPusher::pushResLease(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecStuResLeaseList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getResLeaseBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgResLease *sendMsg = new MsgResLease();
	    sendMsg->setCmdID(RES_LEASE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_RES_LEASE);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 60-账目信息
int DirectPusher::pushAcctItemType(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecAcctItemTypeList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getAcctItemTypeBatch(DB_NUM0,cursor,max,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgAcctItemType *sendMsg = new MsgAcctItemType();
	    sendMsg->setCmdID(ACCT_ITEM_TYPE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_ACCT_ITEM_TYPE);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 61-费用科目组信息
int DirectPusher::pushTbUhomeFeeGroupType(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecFeeGroupTypeList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getFeeGroupTypeBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgFeeGroupType *sendMsg = new MsgFeeGroupType();
	    sendMsg->setCmdID(FEE_GROUP_TYPE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_FEE_GROUP_TYPE);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 62-费用科目
int DirectPusher::pushTbUhomeFeeItemType(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecFeeItemTypeList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getFeeItemTypeBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgFeeItemType *sendMsg = new MsgFeeItemType();
	    sendMsg->setCmdID(FEE_ITEM_TYPE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_FEE_ITEM_TYPE);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 63-账目类型与费用科目关系
int DirectPusher::pushBillAcctFeeItem(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vector<long> retList;
    vecBillAcctFeeItemList dataList;
    servicedb sdb(DB_NUM0, false);

	iRet = sdb.getFeeGroupTypeIdsByOrganIds(DB_NUM0,idList,retList);
	if (SYS_ERR_SUCCESS != iRet || retList.empty())
	{
		LOG_ERROR("get retList fail iRet=[%d] retList.size=[%d]",iRet,retList.size());
		return iRet;
	}

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getBillAcctFeeItemBatch(DB_NUM0,cursor,max,retList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgBillAcctFeeItem *sendMsg = new MsgBillAcctFeeItem();
	    sendMsg->setCmdID(BILL_ACCT_FEE_ITEM_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_BILL_ACCT_FEE_ITEM);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 65-黑白名单
int DirectPusher::pushPersonBlackWhite(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecPersonBlackWhiteList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getPersonBlackWhiteBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgPersonBlackWhite *sendMsg = new MsgPersonBlackWhite();
	    sendMsg->setCmdID(PERSON_BLACK_WHITE_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PERSON_BLACK_WHITE);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

//66-土地
int DirectPusher::pushBlank(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecBlankList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getBlankBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgBlank *sendMsg = new MsgBlank();
	    sendMsg->setCmdID(BLANK_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_BLANK);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

//67-公共区域
int DirectPusher::pushPubArea(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecPubAreaList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getPubAreaBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgPubArea *sendMsg = new MsgPubArea();
	    sendMsg->setCmdID(PUBAREA_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_PUBAREA);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

//68-场地资源
int DirectPusher::pushField(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecFieldList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getFieldBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgField *sendMsg = new MsgField();
	    sendMsg->setCmdID(FIELD_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_FIELD);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

//69-广告位资源
int DirectPusher::pushBillboard(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecBillboardList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getBillboardBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgBillboard *sendMsg = new MsgBillboard();
	    sendMsg->setCmdID(BILLBOARD_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_BILLBOARD);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

int DirectPusher::pushDoorAdminUserAccess(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
	vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
	if (!bSucc || idList.empty())
	{
		LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
		return iRet;
	}

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vecDoorAdminUserAccessTabList dataList;
	servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();

		iRet = sdb.getDoorAdminUserAccess(DB_NUM0,cursor,max,idList,dataList);
		if (SYS_ERR_SUCCESS != iRet)
		{
			LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
			return iRet;
		}

		if(dataList.empty())
		{
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;

		MsgDoorAdminUserAccess *sendMsg = new MsgDoorAdminUserAccess();
		sendMsg->setCmdID(DOOR_ADMINUSER_ACCESS_ADD);
		sendMsg->setDataList(dataList);
		sendMsg->setDataArea(dataAreaCode);
		sendMsg->setChgType(CHANGE_TYPE_ADD);
		sendMsg->setKeyId(KEY_DOOR_ADMINUSER_ACCESS);

		// 插入到内部发送队列中
		// 发送消息
		iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
		delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
	return SYS_ERR_SUCCESS;
}

int DirectPusher::pushDoorUserAccessFull(const string &baseCode, const string &dataAreaCode, long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
	vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
	if (!bSucc || idList.empty())
	{
		LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
		return iRet;
	}

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vecDoorUserAccessFullTabList dataList;
	servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();

		iRet = sdb.getDoorUserAccessFull(DB_NUM0,cursor,max,idList,dataList);
		if (SYS_ERR_SUCCESS != iRet)
		{
			LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
			return iRet;
		}

		if(dataList.empty())
		{
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;

		MsgDoorUserAccessFull *sendMsg = new MsgDoorUserAccessFull();
		sendMsg->setCmdID(DOOR_USER_ACCESS_FULL_ADD);
		sendMsg->setDataList(dataList);
		sendMsg->setDataArea(dataAreaCode);
		sendMsg->setChgType(CHANGE_TYPE_ADD);
		sendMsg->setKeyId(KEY_DOOR_USER_ACCESS_FULL);

		// 插入到内部发送队列中
		// 发送消息
		iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
		delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
	return SYS_ERR_SUCCESS;
}

int DirectPusher::pushCustVisitLog(const string &baseCode, const string &dataAreaCode, long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
	vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getCommunityListByBaseCode(baseCode,dataAreaCode,organId,idList);
	if (!bSucc || idList.empty())
	{
		LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
		return iRet;
	}

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vecstCustVisitLogTabList dataList;
	servicedb sdb(DB_VISIT, false);

	do{
		curCount = 0;
		dataList.clear();

		iRet = sdb.getCustVisitLog(DB_VISIT,cursor,max,idList,dataList);
		if (SYS_ERR_SUCCESS != iRet)
		{
			LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
			return iRet;
		}

		if(dataList.empty())
		{
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;

		MsgCustVisitLog *sendMsg = new MsgCustVisitLog();
		sendMsg->setCmdID(CUST_VISIT_LOG_ADD);
		sendMsg->setDataList(dataList);
		sendMsg->setDataArea(dataAreaCode);
		sendMsg->setChgType(CHANGE_TYPE_ADD);
		sendMsg->setKeyId(KEY_CUST_VISIT_LOG);

		// 插入到内部发送队列中
		// 发送消息
		iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
		delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
	return SYS_ERR_SUCCESS;
}

//POST73-岗位信息
int DirectPusher::pushPost(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecPostList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getPostBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgPost *sendMsg = new MsgPost();
	    sendMsg->setCmdID(POST_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_POST);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

//POST74-人员与岗位关系
int DirectPusher::pushUserPostRel(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }
	
	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	vector<long> retList;
    vecUserPostRelList dataList;
    servicedb sdb(DB_NUM0, false);

	iRet = sdb.getPostIdsByOrganIds(DB_NUM0,idList,retList);
	if (SYS_ERR_SUCCESS != iRet || retList.empty())
	{
		LOG_ERROR("get retList fail iRet=[%d] retList.size=[%d]",iRet,retList.size());
		return iRet;
	}

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getUserPostRelBatch(DB_NUM0,cursor,max,retList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgUserPostRel *sendMsg = new MsgUserPostRel();
	    sendMsg->setCmdID(USER_POST_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_USER_POST_REL);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 75-设备属性与组织机构关系表
int DirectPusher::pushEquipmentAttrOrganRel(const string& baseCode,const string& dataAreaCode,long organId)
{
    int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecEquipmentAttrOrganRelList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipmentAttrOrganRelBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgEquipmentAttrOrganRel *sendMsg = new MsgEquipmentAttrOrganRel();
	    sendMsg->setCmdID(EQUIPMENT_ATTR_ORGAN_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIPMENT_ATTR_ORGAN_REL);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

// 76-设备类型与组织机构关系
int DirectPusher::pushEquipmentOrganRel(const string& baseCode,const string& dataAreaCode,long organId)
{
	int iRet = SYS_DB_QUERY_FAILED;
	bool bSucc = false;
    vector<long> idList;

	bSucc = SubscribeAuth::getInstance()->getOrganListByBaseCode(baseCode,dataAreaCode,organId,idList);
    if (!bSucc || idList.empty())
    {
        LOG_ERROR("get idList fail bSucc=[%d] idList.size=[%d]",bSucc,idList.size());
        return iRet;
    }

	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
    vecEquipmentOrganRelList dataList;
    servicedb sdb(DB_NUM0, false);

	do{
		curCount = 0;
		dataList.clear();
	
		iRet = sdb.getEquipmentOrganRelBatch(DB_NUM0,cursor,max,idList,dataList);
	    if (SYS_ERR_SUCCESS != iRet)
	    {
	    	LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,dataList.size());
	        return iRet;
	    }

		if(dataList.empty())
		{	
			// 本次查询没有数据
			break;
		}

		curCount = dataList.size();
		total += curCount;
		cursor += curCount;
		
	    MsgEquipmentOrganRel *sendMsg = new MsgEquipmentOrganRel();
	    sendMsg->setCmdID(EQUIPMENT_ORGAN_REL_ADD);
	    sendMsg->setDataList(dataList);
	    sendMsg->setDataArea(dataAreaCode);
	    sendMsg->setChgType(CHANGE_TYPE_ADD);
	    sendMsg->setKeyId(KEY_EQUIPMENT_ORGAN_REL);

	    // 插入到内部发送队列中
	    // 发送消息
	    iRet = m_sendHandler->Do_MqMsg_Send(sendMsg,baseCode);
	    delete sendMsg;

	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
    return SYS_ERR_SUCCESS;
}

//走配置的数据分域
int DirectPusher::pushMDCA(const string& baseCode,const string& dataAreaCode,long organId)
{
	if(baseCode.length() <= 0 || dataAreaCode.length() <= 0 || m_sendHandler == nullptr)
	{
		LOG_DEBUG("param invalid baseCode=[%s] dataAreaCode=[%s] m_sendHandler = nullptr",baseCode.c_str(),dataAreaCode.c_str());
		return SYS_ERR_SUCCESS;
	}
		
	PtrHandler ptr(new Handler);
	ptr->Init("",m_sendHandler);
	return ptr->PushAll(baseCode,dataAreaCode,organId);	
}


