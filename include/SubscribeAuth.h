/********************************************
 **  模块名称：订阅鉴权类 SubscribeAuth
 **  模块功能: 用于数据推送鉴权
 **  模块简述: 订阅鉴权类头文件
 **  编 写 人: wanghao
 **  日    期: 2018.08.27
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/
#ifndef __SUBSCRIBE_AUTH__
#define __SUBSCRIBE_AUTH__

#include <map>
#include <set>
#include <vector>
#include <string>
#include <list>
#include <pthread.h>
#include "datatypes.h"
#include "EntryProtocol.pb.h"
#include "msg.h"

class SubscribeAuth
{
public:
	typedef std::multimap< std::string, std::pair<std::string,int> > BaseCodeMap;
    typedef std::pair< std::vector<long>, std::vector<long> > OrganComPair;
	typedef std::vector< OrganComPair* >   OrganComVec;
	typedef std::vector<long>::iterator  OrganComIdItor;
    typedef std::set<long>  IdDictionary;
    typedef std::set<long>::iterator   IdDicItor;
    typedef std::multimap< std::string, std::string > LocationCodeMap;
	typedef std::vector< directPushInfo > DirectPushList;

	static SubscribeAuth *getInstance();
	bool init(int nDataCache);
	bool flush();
    bool loadData();
    void clear();
    void print();
	bool authByOrganId(long organId);
	bool authByCommunityId(long communityId);
    bool authByOpts(const std::string &dataarea, const std::string &basecode, long organId, long communityId);
    bool authByLocationCode(const std::string &basecode, const std::string &locationCode);
    bool isExitLocationCode(const std::string &basecode);
	bool getBaseCodeList(const Msg *pMsg,const std::string &dataarea, std::vector<std::string> &basecode);
	
	bool getDirectPushList(DirectPushList& list);
	bool removeDirectPushInfoById(const long subscribeId);

	bool getOrganListByBaseCode(const std::string& baseCode,const std::string &dataAreaCode,long organId,std::vector<long>& organList);
	bool getCommunityListByBaseCode(const std::string &baseCode,const std::string &dataAreaCode,long organId,std::vector<long>& communityList);

	bool checkDataCache();
	bool checkConfigArea(const std::string &tableName);
	bool checkMDCALock(const std::string &areaCode);

	bool deal(string &tablename,::com::alibaba::otter::canal::protocol::Entry &entryMsg);
	bool getSysCodesByAreaCode(const std::string &dataarea,long organId,long communityId, std::set<std::string> &syscodeList);
	bool loadLocationCodeAndDirectPushInfo();
	
    ~SubscribeAuth();
private:
	SubscribeAuth() { }
	SubscribeAuth(const SubscribeAuth &auth) { }
    SubscribeAuth operator=(const SubscribeAuth &auth) { }
	
	static SubscribeAuth *m_instance;          // 实例指针
	BaseCodeMap m_basecodeMap;                 // 数据域、basecode、权限表映射关系
	OrganComVec m_organcomVec;                 // 保存数据域、basecode对应组织机构ID、项目ID权限表
    IdDictionary m_organIdDic;                 // 组织机构ID权限字典
    IdDictionary m_communityIdDic;             // 项目ID权限字典
    LocationCodeMap m_locationCodeMap;         // 常住地和basecode映射关系表
    DirectPushList m_directPushList;   		   // 定向推送信息列表
    
	pthread_rwlock_t m_rwlock;                 // 读写锁
	int m_nDataCache;							   // 采用订阅缓存方案标志 1采用新的方案
};

#endif //__SUBSCRIBE_AUTH__
