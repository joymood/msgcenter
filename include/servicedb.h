/****************************************************************************************
*Copyrights  2014:深圳四格互联信息技术有限公司
*All rights reserved.
*
* Filename:	basicdeal.h	
* Indentifier:		
* Description:	数据库封装**
* Version:		V1.0
* Author:		duzw
* Finished:	2015年3月28日
* History:
******************************************************************************************/
#ifndef __SERVICE_DB_H__
#define __SERVICE_DB_H__

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "MySQLDBPool.h"
#include "datatypes.h"
#include "datacache.h"
#include "EntryProtocol.pb.h"
#include "SubscribeAuth.h"


using namespace std;
using namespace multidb;
extern char szDbSchema[32];
extern char szDbSchema1[32];
extern char szDbSchema2[32];

class servicedb
{
public:
    servicedb(int dbid, bool recon = false);
    ~servicedb();

    // 检查数据库连接有效性,如果无效，进行重连(该函数会抛出数据库异常)
    void chkDbConn();
	// 检查连接是否有效
	bool isValid()
	{
		return !(m_connect == NULL);
	}

    // 订阅权限过滤查询使用的函数 begin
    // 获取订阅信息到map中(dataarea和basecode对应关系)
    int LoadBaseCode();

    int LoadBaseCodeMap(SubscribeAuth::BaseCodeMap &basecodeMap);
    int loadLocationCodeMap(SubscribeAuth::LocationCodeMap &locationCodeMap);
	int loadDirectPushList(SubscribeAuth::DirectPushList& directPushList);

	/*************缓存加载逻辑************/	
	int LoadOrgan(unordered_map<long,string> &organIdToOrganCode);
	int LoadOrganComRel(unordered_multimap<long,long> &communityIdToOrganId);
	int LoadMainDataArea(unordered_map<long,string> &areaIdToAreaCode);
	int LoadMainDriveSystem(unordered_map<long,MainDriveSystem> &systemIdToMds);
	int LoadMainSubscribe(unordered_map<long,PtrMainSubscribe> &subscribeIdToMs);
	int LoadMainDataConfigArea(unordered_map<string,PtrMDCA> &areaCodeToMDCA);
	int LoadMainDataConfigField(const string &areaCode,unordered_map<string,unordered_map<string,string> > &mmField);
	
	int DcGetOrganCodeByOrganId(long organId,string &organCode,int &status);
	int DcGetOrganIdByCommunityId(long communityId,map<long,int> &organStatus);
	int DcGetAreaCodeByAreaId(long areaId,string &areaCode,int &status);
	int DcGetMainDriveSystemBySystemId(long systemId,MainDriveSystem &mds,int &status);
	int DcGetMainSubscribeBySubscribeId(long subscribeId,PtrMainSubscribe &ptrms,int &status);
	int DcGetMainDataConfigAreaByAreaCode(const string &areaCode,PtrMDCA &ptrmdca,int &status);
	int DcGetMainDataConfigFieldByAreaCode(const string &areaCode,PtrMDCF ptrmdcf,int &status);
	int DcGetMainDataConfigRelByAreaCode(const string &areaCode,PtrMDCR ptrmdcr,int &status);
	
	//单表批量获取数据
	int GetDataBatch(int db, long cursor, long max,const vector<string> &fieldvec,const string &sql,::com::alibaba::otter::canal::protocol::RowChange& rowChgBody);
	int GetDataBySql(int db,const string &sql,const vector<string> &fieldvec, map<string,string> &mValue);
	/*************缓存加载逻辑************/	
	
    // 返回订阅表对应的organId集合
    int LoadOrganIdList();

    // 返回organId对应的communityId集合
    int LoadCommunityIdList();

    // 根据organcode模糊查询自身及旗下所有organId集合
    int GetAllOrgIdListByOrgCode(const string& sOrganCode, vecIDList &vIdList);

    // 通过basecode、areacode获取organid集合(包括自身及子节点)
    int GetOrganIdList(const string& sBaseCode, const string& sAreaCode, vecIDList& vecOrganIdList);

    // 返回organId对应的communityId集合
    int QueryCommunityIdList(vecIDList& vOrganIdList, vecIDList& vCommIdList);
    // 订阅权限过滤使用的函数 end


    // 业务相关的查询函数 begin
    // 查询组织机构表(organ)
    int QueryOrganInf(const int iOrganId, stuOrganTab& stuOrganInf);

    // 查询实体组织机构表(tb_uhome_organ)
    int QueryTbUhomeOrganInf(const int iOrganId, stuTbUhomeOrganTab& stuTbUhomOrganInf);

    // 查询项目信息表(tb_uhome_community)
    int QueryTbUhomeCommunity(const int iCommunityId, stuTbUhomeCommunityTab& stuTbUhomeCommunityInf);

    // 查询第三方项目ID(tb_uhome_community)
    int QueryThirdCommunityId(const int iCommunityId, string& thirdCommunityId);

    // 查询项目和组织机构关系(organ_com_rel)
    int QueryOrganComRelInf(const int iCommunityId, stuOrganComRelTab& stuOrganComRelInf);

	// 查询虚拟组织机构id(organ_com_rel)
	int QueryVirtualOrganId(const long iCommunityId, long& iVirtualOrganId);

    // 查询项目对应的thirdId map
    int QueryOrganThirdIdMap(const std::vector<long>& idList, std::map<long,string>& mThird);

    // 查询组织关系表(organ_rel)
    int QueryOrganRelInf(const int iOrganId, stuOrganRelTab& stuOrganRelInf);

    // 查询区域位置关系表
    int QueryAreaPositionInf(const int iCommunityId, const int iPositionId, stuAreaPositionTab& stuAreaPositionInf);

    // 查询楼栋信息
    int QueryBuildInf(const int iBuildId, stuTbUhomeBuildTab& stuTbUhomeBuildInf);

    // 查询人员信息表
    int QueryPersonInf(const int iPersonId, stuPersonTab& stuPersonInf);

    // 查询客户信息表
    int QueryCustomerInf(const int iCustId, stuCustomerTab& stuCustomerInf);

    // 查询企业客户额外信息
    int queryCustExtInf(const int& c_id, stuCustExtTab& stuCustExtInf);

    // 查询职业名称
    int QueryJobTitle(const int iJobId, stuJobTitleTab& stuJobTitleInf);

    // 查询客户房屋关系
    int QueryCustHouseRel(const int iRelId, stuCustHouseRelTab& stuCustHouseRelInf);

    // 查询车场信息
    int QueryParkingPlace(const long iParkingPlaceId, stuParkingPlaceInfoTab& stuParkingPlaceInf);

    // 查询区域信息
    int QueryTbUhomeArea(const long iAreaId, stuTbUhomeAreaTab& stuAreaInf);

    // 根据楼栋id和单元名称获取单元id
    int QueryUnitIdByBuildIdName(const long iBuildId, const string &strUnitName, long &iUnitId);

    // 根据车位id获取客户id
    int QueryCustIdByParkingId(long iParkingId, long &iCustId);

	// 获取一个一级物业
	int getOneTopOrganId(string& organIds,int& organId);

	//根据系统编码获取一级物业
	int getTopOrganIdBybaseCode(string& baseCode,int& organId);

	//根据organid获取公司编码
	int getCompanyCode(int organId,string &companyCode);

	//根据员工ID获取关联的其中一个职位名称
	int getJobNameByUserId(const long userId,const long organId,string& jobName);

	//根据职位ID列表获取组织机构与职位名称关联信息
	int getJobOrganInfoByJobIds(vector<long>& jobIds,map<long,string>& organJobMap);

    //根据项目id查询项目位置信息
    int QueryPositionInfoByCommId(const long commId, stuTbUhomeCommunityPositionTab &position);
    //根据客户Id查询第三方客户Id
    int getThirdCustIdByCustId(const int& custId, string &thirdCustId);
    //根据objId查询第三方房屋Id
    int getThirdResIdByObjId(const int& objId, string &thirdResId);

	//根据业务系统ID获取业务系统编码
	int getBaseCodeById(const long systemId,string& baseCode,long& organId);

	//根据数据域ID 获取数据域编码
	int getDataAreaCodeById(const long dataAreaId,string& dataAreaCode);
    //根据feeGroupTypeId查询organId
    int queryOrganIdByFeeGroupTypeId(long& organId, const long& feeGroupTypeId);
    //根据feeItemTypeId查询organId
    int queryOrganIdByfeeItemTypeId(long& organId, const long& feeItemTypeId);
	// 根据设备供应商id查询供应商名称
	int getEquipmentSupplierNameById(long id, std::string &strName );

    // 业务相关查询函数 end

	//定向推送begin	
	int getOrganBatch(int db, long cursor, long max, vector<long>& idList, vecOrganList& dataList);
	int getCommunityBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeCommList& dataList);
	int getPositionBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeCommPosiList& dataList);
	int getAreaBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeAreaList& dataList);
	int getBuildBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeBuildList& dataList);
	int getUnitBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeBuildUnitList& dataList);
	int getHouseBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeHouseList& dataList);
	int getUserBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeAdminUserList& dataList);
	int getCustBatch(int db, long cursor, long max, vector<long>& idList, vecCustomerList& dataList);
	int getRelBatch(int db, long cursor, long max, vector<long>& idList, vecCustHouseList& dataList);
	int getCarBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeCarInfoList& dataList);
	int getParkingPlaceBatch(int db, long cursor, long max, vector<long>& idList, vecParkingPlaceInfList& dataList);
	int getEquipBatch(int db, long cursor, long max, vector<long>& idList, vecEquipMentInfoList& dataList);
	int getCustAreaBatch(int db, long cursor, long max, vector<long>& idList, vecOrganAreaRelList& dataList);
	int getCarPlaceBatch(int db, long cursor, long max, vector<long>& idList, vecParkingTabList& dataList);
	int getCustCarRelBatch(int db, long cursor, long max, vector<long>& idList, vecCustCarRelList& dataList);
	int getJobTitleBatch(int db, long cursor, long max, vector<long>& idList, vecJobTitleList& dataList);
	//int getAppUserBatch(int db, long cursor, long max, vector<long>& idList, xxx& dataList);
	int getParkingEquipBatch(int db, long cursor, long max, vector<long>& idList, vecParkingEquipmentList& dataList);
	int getParkingEquipAuthBatch(int db, long cursor, long max, vector<long>& idList, vecParkingEquipAuthList& dataList);
	int getParkingCardRelBatch(int db, long cursor, long max, vector<long>& idList, vecBillOwnerParkingCardRelList& dataList);
	int getParkingCardDefBatch(int db, long cursor, long max, vector<long>& idList, vecBillParkingCardDefList& dataList);
	int getEquipTypeBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentList& dataList);
	int getEquipAttrBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentAttrList& dataList);
	int getEquipAttrValBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentAttrValList& dataList);
	int getEquipInstBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentInstList& dataList);
	int getEquipInstAttrBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentInstAttrList& dataList);	

    int getEquipmentInstRelBatch(int db, long cursor, long max, vector<long>& idList, vecEquipmentInstRelList& dataList);

    int getTbUhomeDoorBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeDoorList& dataList);

    int getTbUhomeUserAccessBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeUserAccessList& dataList);

    int getTbUhomeUserAreaRelBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeUserAreaRelList& dataList);

    int getTbUhomeCarInfoBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeCarInfoList& dataList);

    int getTbUhomePlaceAreaBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomePlaceAreaList& dataList);

    int getParkingLaneBatch(int db, long cursor, long max, vector<long>& idList, vecParkingLaneList& dataList);

    int getParkingDoorBatch(int db, long cursor, long max, vector<long>& idList, vecParkingDoorList& dataList);

    int getTbUhomeEquipmentAttrValRel(int db, long cursor, long max, vecTbUhomeEquipmentAttrValRelList& dataList);

    int getTbUhomeEquipmentAttrRelBatch(int db, long cursor, long max,vecTbUhomeEquipmentAttrRelList& dataList);

    int getBillParkingCardBatch(int db, long cursor, long max, vector<long>& idList, vecBillParkingCardList& dataList);

    int getParkingCardTypeAuthBatch(int db, long cursor, long max, vector<long>& idList, vecParkingCardTypeAuthList& dataList);

    int getParkingSentryBatch(int db, long cursor, long max, vector<long>& idList, vecParkingSentryList& dataList);

    int getEquipmentTemplateAttrBatch(int db, long cursor, long max, vector<long>& idList, vecEquipmentDtTemplateDetailAttrList& dataList);

    int getEquipThresholdAttrBatch(int db, long cursor, long max, vector<long>& idList, vecEquipmentThresHoldAttrList& dataList);

    int getCardTypeParkingRelBatch(int db, long cursor, long max, vecCardTypeParkingRelList& dataList);

    int getTBUhomeFloorBatch(int db, long cursor, long max, vector<long>& idList, vecStuTbUhomeFloorList& dataList);

    int getResLeaseBatch(int db, long cursor, long max, vector<long>& idList, vecStuResLeaseList& dataList);
    
    int getAcctItemTypeBatch(int db, long cursor, long max, vecAcctItemTypeList& dataList);
    
    int getFeeGroupTypeBatch(int db, long cursor, long max, vector<long>& idList, vecFeeGroupTypeList& dataList);

    int getFeeItemTypeBatch(int db, long cursor, long max, vector<long>& idList, vecFeeItemTypeList& dataList);

    int getBillAcctFeeItemBatch(int db, long cursor, long max, const vector<long>& idList, vecBillAcctFeeItemList& dataList);

    int getPersonBlackWhiteBatch(int db, long cursor, long max, const vector<long>& idList,vecPersonBlackWhiteList& dataList);

	//66-土地
	int getBlankBatch(int db, long cursor, long max, const vector<long>& idList,vecBlankList& dataList);

	//67-公共区域
	int getPubAreaBatch(int db, long cursor, long max, const vector<long>& idList,vecPubAreaList& dataList);

	//68-场地资源
	int getFieldBatch(int db, long cursor, long max, const vector<long>& idList,vecFieldList& dataList);

	//69-广告位资源
	int getBillboardBatch(int db, long cursor, long max, const vector<long>& idList,vecBillboardList& dataList);

	//
	int getDoorAdminUserAccess(int db, long cursor, long max, const vector<long>& idList, vecDoorAdminUserAccessTabList& dataList);

	//
	int getDoorUserAccessFull(int db, long cursor, long max, const vector<long>& idList, vecDoorUserAccessFullTabList& dataList);

	//
	int getCustVisitLog(int db, long cursor, long max, const vector<long>& idList, vecstCustVisitLogTabList& dataList);

	//POST73-岗位信息
	int getPostBatch(int db, long cursor, long max, const vector<long>& idList,vecPostList& dataList);
	//POST74-人员与岗位关系
	int getUserPostRelBatch(int db, long cursor, long max, const vector<long>& idList,vecUserPostRelList& dataList);

	//75-设备属性与组织机构关系表
	int getEquipmentAttrOrganRelBatch(int db, long cursor, long max, const vector<long>& idList,vecEquipmentAttrOrganRelList& dataList);
	//76-设备类型与组织机构关系
	int getEquipmentOrganRelBatch(int db, long cursor, long max, const vector<long>& idList,vecEquipmentOrganRelList& dataList);


	//定向推送end

	//根据parking_id获取cust_house_rel_id
	int getCustHouseRelIdByParkingId(int db,long iParkingId, long &iCustHouseRelId);
	//根据cust_house_rel_id获取cust_id
	int getCustIdByCustHouseRelId(int db, long &iCustHouseRelId, long iCustId);
	
	//根据baseCode、areaCode获取organId列表
	int getOrganIdsByBaseCodeAreaCode(int db,const string& baseCode,const string& areaCode, vector<long>& organIdList);
	//根据organId列表获取organCode列表
	int getOrganCodesByOrganIds(int db,const vector<long>& organIds,set<string>& organCodes);
	//根据communityId列表获取CUST_HOUSE_REL_ID列表
	int getCustHouseRelIdsByCommunityIds(int db,vector<long>& idList,vector<long>& retList);	
	//根据communityId列表获取area_id列表
	int getAreaIdsByCommunityIds(int db,vector<long>& idList,vector<long>& retList);
	//根据communityId列表获取place_id列表
	int getPlaceIdsByCommunityIds(int db,vector<long>& idList,vector<long>& retList);	
	//根据communityId列表获取fee_group_type_id列表
	int getFeeGroupTypeIdsByOrganIds(int db,vector<long>& idList,vector<long>& retList);
	//根据organId列表获取post_id列表
	int getPostIdsByOrganIds(int db,vector<long>& idList,vector<long>& retList);
	//根据postId列表获取organId
	int getOrganIdByPostId(int db,long postId,long& organId);
	//根据字典ID查询字段名称
	int getOrganDictionaryById(long dictId, string& dictName);
	//根据organId查询organCode
	int getOrganCodeByOrganId(long organId, string& organCode);
	//根据organCode查询本级及子级organId
	int getOrganIdsByOrganCode(string& organCode,vector<long>& idList);
	//根据organId列表查询CommunityId列表
	int getCommunityIdsByOrganIds(vector<long>& organIds,vector<long>& idList);
	//
	int getAllSubOrganId(vector<long>& organIds);
	
private:
    void vecIdsToQueryString(const vector<long> &vecIds, string &sQuery);

private:
    Connection *m_connect;  // 查询连接句柄
	int m_dbid;             // 数据库id
};

#endif
