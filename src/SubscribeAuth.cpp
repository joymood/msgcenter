/********************************************
 **  模块名称：订阅鉴权类 SubscribeAuth
 **  模块功能: 用于数据推送鉴权
 **  模块简述: 订阅鉴权类实现
 **  编 写 人: wanghao
 **  日    期: 2018.08.27
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/


#include "SubscribeAuth.h"
#include "log.h"
#include "servicedb.h"
#include "ThreadLockGuard.h"
#include "publicfuc.h"



SubscribeAuth* SubscribeAuth::m_instance = new SubscribeAuth();


SubscribeAuth::~SubscribeAuth()
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		Singleton<DataCache>::instance()->Destory();
	}
	
    for (OrganComVec::iterator it = m_organcomVec.begin(); it != m_organcomVec.end(); ++it)
    {
        delete *it;
    }
}


SubscribeAuth* SubscribeAuth::getInstance()
{
    return m_instance;
}

bool SubscribeAuth::init(int nDataCache)
{
    int ret = 0;
	m_nDataCache = nDataCache;
    ret = pthread_rwlock_init(&m_rwlock, NULL);
    if (ret)
    {
        LOG_ERROR("init rwlock failed");
        return false;
    }

	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		if(!Singleton<DataCache>::instance()->Init())
		{
			LOG_ERROR("DataCache Init() failed");
			return false;
		}

		if(!loadLocationCodeAndDirectPushInfo())
		{
			LOG_ERROR("load location code or direct push info failed");
			return false;
		}
	}
	else
	{
		if (!loadData())
	    {
	        LOG_ERROR("load data failed");
	        return false;
	    }
	}
	
    return true;
}

bool SubscribeAuth::flush()
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		if(!loadLocationCodeAndDirectPushInfo())
		{
			LOG_ERROR("load location code or direct push info failed");
			return false;
		}
	}
	else
	{
		// 清除缓存
	    clear();

	    if (!loadData())
	    {
	        LOG_ERROR("flush data failed");
	        return false;
	    }
	}
	
    return true;
}

void SubscribeAuth::clear()
{
	if(m_nDataCache != SUBSCRIBE_DATA_CACHE)
	{
		RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);
	    for (OrganComVec::iterator it = m_organcomVec.begin(); it != m_organcomVec.end(); ++it)
	    {
	        delete *it;
	    }
	    m_organcomVec.clear();
	    m_basecodeMap.clear();
	    m_organIdDic.clear();
	    m_communityIdDic.clear();
	}

    return;
}

bool SubscribeAuth::loadData()
{
    int ret = 0;
	servicedb db2(DB_NUM2, false);

    // 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);
    
	ret = db2.LoadBaseCodeMap(m_basecodeMap);
    if (ret)
    {
        LOG_ERROR("load basecode map failed");
        return false;
    }
    

	servicedb db(DB_NUM0, false);
    BaseCodeMap::iterator it = m_basecodeMap.begin();
    for (int i = 0;it != m_basecodeMap.end(); ++it,++i)
    {
        OrganComPair *pOrganCom = new OrganComPair();
        m_organcomVec.push_back(pOrganCom);

        //查询数据域、basecode对应具有订阅权限的组织机构ID列表
        ret = db.GetOrganIdList(it->second.first, it->first, pOrganCom->first);
        if (ret)
        {
            LOG_ERROR("load organId list failed, basecode[%s], dataarea[%s]",it->second.first.c_str(), it->first.c_str());
            return false;
        }

		if(!pOrganCom->first.empty())
		{		
	        //查询数据域、basecode对应具有订阅权限的项目ID列表
	        ret = db.QueryCommunityIdList(pOrganCom->first, pOrganCom->second);
	        if (ret)
	        {
	            LOG_ERROR("load communityId list failed, basecode[%s], dataarea[%s]",it->second.first.c_str(), it->first.c_str());
	            return false;
	        }
		}

        //关联对应组织机构，项目权限表索引      
        it->second.second = i;
    }
    
    
    //生成具有订阅权限的组织机构ID、项目ID字典
    OrganComVec::iterator ocItor = m_organcomVec.begin();
    for (;ocItor != m_organcomVec.end(); ++ocItor)
    {
        // 组织机构
        for(OrganComIdItor it = (*ocItor)->first.begin(); it != (*ocItor)->first.end(); ++it)
        {
            m_organIdDic.insert(*it);
        }

        // 项目
        for(OrganComIdItor it = (*ocItor)->second.begin(); it != (*ocItor)->second.end(); ++it)
        {
            m_communityIdDic.insert(*it);
        }
    }

    if (ret)
    {
        LOG_ERROR("load basecode map failed");
        return false;
    }
    
	//常住地(location_code)和basecode映射
	ret = db2.loadLocationCodeMap(m_locationCodeMap);
    if (ret)
    {
        LOG_ERROR("load locationCode map failed");
        return false;
    }

	ret = db2.loadDirectPushList(m_directPushList);
    //LOG_INFO("m_directPushList.size=[%d]", m_directPushList.size());
    if (SYS_ERR_SUCCESS != ret)
    {
        LOG_ERROR("load direct push list failed");
        return false;
    }
    
    return true;
}


bool SubscribeAuth::loadLocationCodeAndDirectPushInfo()
{
	int ret = 0;
	servicedb db(DB_NUM2, false);

	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);
		
    //常住地(location_code)和basecode映射
    ret = db.loadLocationCodeMap(m_locationCodeMap);
    if (ret)
    {
        LOG_ERROR("load locationCode map failed");
        return false;
    }

    ret = db.loadDirectPushList(m_directPushList);
    //LOG_INFO("m_directPushList.size=[%d]", m_directPushList.size());
    if (SYS_ERR_SUCCESS != ret)
    {
        LOG_ERROR("load direct push list failed");
        return false;
    }
    
    return true;	
}

bool SubscribeAuth::checkDataCache()
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		return true;
	}

	return false;
}

bool SubscribeAuth::checkConfigArea(const std::string &tableName)
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		return Singleton<DataCache>::instance()->CheckConfigArea(tableName);
	}

	return false;
}

bool SubscribeAuth::checkMDCALock(const std::string &areaCode)
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		return Singleton<DataCache>::instance()->CheckMDCALock(areaCode);
	}

	return false;
}

bool SubscribeAuth::deal(string &tablename,::com::alibaba::otter::canal::protocol::Entry &entryMsg)
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		Singleton<DataCache>::instance()->Deal(tablename,entryMsg);
	}

	return true;
}

bool SubscribeAuth::getSysCodesByAreaCode(const std::string &dataarea,long organId,long communityId, std::set<std::string> &syscodeList)
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		return Singleton<DataCache>::instance()->getSysCodesByAreaCode(dataarea,organId,communityId,syscodeList);
	}
	else
	{
		return true;
	}	
}

bool SubscribeAuth::authByOrganId(long organId)
{	
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		if(!Singleton<DataCache>::instance()->authByOrganId(organId))
		{
			return false;
		}
	}
	else
	{
		// 加锁
	    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
	    IdDicItor it = m_organIdDic.find(organId);
	    if (it == m_organIdDic.end())
	    {
	        return false;
	    }
	}

    return true;
}

bool SubscribeAuth::authByCommunityId(long communityId)
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		if(!Singleton<DataCache>::instance()->authByCommunityId(communityId))
		{
			return false;
		}
	}
	else
	{
		// 加锁
	    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
	    IdDicItor it = m_communityIdDic.find(communityId);
	    if (it == m_communityIdDic.end())
	    {
	        return false;
	    }
	}
	
    return true;    
}

bool SubscribeAuth::authByOpts(const std::string &dataarea, const std::string &basecode, long organId, long communityId)
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		if(Singleton<DataCache>::instance()->authByOpts(dataarea, basecode,organId,communityId))
		{
			return true;
		}
	}
	else
	{
		 int index = 0;
	    
	    // 加锁
	    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
	    
	    BaseCodeMap::iterator iterBeg = m_basecodeMap.lower_bound(dataarea);
	    BaseCodeMap::iterator iterEnd = m_basecodeMap.upper_bound(dataarea);
	    for (; iterBeg != iterEnd; ++iterBeg)
	    {
	        if (!iterBeg->second.first.compare(basecode))
	        {
	            index = iterBeg->second.second;
	            break;
	        }
	    }

	    if (iterBeg == iterEnd)
	    {
	        LOG_ERROR("not found basecode[%s]", basecode.c_str());
	        return false;
	    }

	    if (organId != 0)
	    {
	        OrganComIdItor it = m_organcomVec[index]->first.begin();
	        for (; it != m_organcomVec[index]->first.end(); ++it)
	        {
	            if (*it == organId)
	            {
	                return true;
	            }
	        }
	    }
	    else if (communityId != 0)
	    {
	        OrganComIdItor it = m_organcomVec[index]->second.begin();
	        for (; it != m_organcomVec[index]->second.end(); ++it)
	        {
	            if (*it == communityId)
	            {
	                return true;
	            }
	        }       
	    }
	    else
	    {
	        LOG_ERROR("organId and communityId are 0");
	    }	
	}

    return false;
}

bool SubscribeAuth::authByLocationCode(const string &basecode, const string &locationCode)
{
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
    
    LocationCodeMap::iterator iterBeg = m_locationCodeMap.lower_bound(basecode);
    LocationCodeMap::iterator iterEnd = m_locationCodeMap.upper_bound(basecode);

    for (; iterBeg != iterEnd; ++iterBeg)
    {
        if (!iterBeg->second.compare(locationCode))
        {
            break;
        }
    }

    if (iterBeg == iterEnd)
    {
        LOG_ERROR("not found basecode[%s]", basecode.c_str());
        return false;
    }

    return true;
}

bool SubscribeAuth::isExitLocationCode(const string &basecode)
{
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);

    auto iter = m_locationCodeMap.find(basecode);

    if(m_locationCodeMap.end() == iter)
    {
        return false;
    }

    return true;
}
bool SubscribeAuth::getBaseCodeList(const Msg *pMsg, const std::string &dataarea, std::vector<string> &basecode)
{
	if(m_nDataCache == SUBSCRIBE_DATA_CACHE)
	{
		basecode.clear();
		if(pMsg != nullptr)
		{
			const std::set<string> &syscodeSet = pMsg->getAreaCodeList();
			basecode.resize(syscodeSet.size());
			std::copy(syscodeSet.begin(),syscodeSet.end(),basecode.begin());
		}
	}
	else
	{
		 // 加锁
	    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
	    
	    BaseCodeMap::iterator iterBeg = m_basecodeMap.lower_bound(dataarea);
	    BaseCodeMap::iterator iterEnd = m_basecodeMap.upper_bound(dataarea);
	    for (; iterBeg != iterEnd; ++iterBeg)
	    {
	        basecode.push_back(iterBeg->second.first);
	    }    
	}

	return true;
}

bool SubscribeAuth::getDirectPushList(SubscribeAuth::DirectPushList& list)
{
    // 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);

    list = m_directPushList;
    
    return true;
}

bool SubscribeAuth::removeDirectPushInfoById(const long subscribeId)
{
    // 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);
    
    SubscribeAuth::DirectPushList::iterator it = m_directPushList.begin();
    while (it != m_directPushList.end())
    {
        if (subscribeId == it->subscribeId)
        {
            m_directPushList.erase(it);
            break;
        }
        ++it;
    }
    
    return true;
}

bool SubscribeAuth::getOrganListByBaseCode(const string& baseCode,const string &dataAreaCode,long organId,vector<long>& organList)
{
	//organId <= 0不存在(容错处理) 采用新缓存方案，必须走else逻辑
	if(organId <= 0 && m_nDataCache != SUBSCRIBE_DATA_CACHE)
	{
		int index = 0;  
	    // 加锁
	    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
	    
	    BaseCodeMap::iterator iterBeg = m_basecodeMap.lower_bound(dataAreaCode);
	    BaseCodeMap::iterator iterEnd = m_basecodeMap.upper_bound(dataAreaCode);
	    for (; iterBeg != iterEnd; ++iterBeg)
	    {
	        if (!iterBeg->second.first.compare(baseCode))
	        {
	            index = iterBeg->second.second;
	            break;
	        }
	    }

	    if (iterBeg == iterEnd)
	    {
	        LOG_ERROR("not found basecode[%s]", baseCode.c_str());
	        return false;
	    }

	    OrganComIdItor it = m_organcomVec[index]->first.begin();
	    for (; it != m_organcomVec[index]->first.end(); ++it)
	    {
	        organList.push_back(*it);
	    }
	}
	else
	{
		int nRet = 0;
    	servicedb db(DB_NUM0, false);

		string organCode = ""; 

		//查询organCode
		nRet = db.getOrganCodeByOrganId(organId,organCode);
		if(nRet != SYS_ERR_SUCCESS || organCode.empty())
		{
			LOG_ERROR("get organ_code fail nRet=[%d] organCode=[%s]",nRet,organCode.c_str());
			return false;
		}

		//根据organCode查询本级及子级organId
		nRet = db.getOrganIdsByOrganCode(organCode,organList);
		if(nRet != SYS_ERR_SUCCESS || organList.empty())
		{
			LOG_ERROR("get communityIds fail nRet=[%d] organList.size=[%d]",nRet,organList.size());
			return false;
		}
	}

    return true;
}

bool SubscribeAuth::getCommunityListByBaseCode(const std::string &baseCode,const std::string &dataAreaCode,long organId,std::vector<long>& communityList)
{
	//organId <= 0不存在(容错处理) 采用新缓存方案，必须走else逻辑
	if(organId <= 0 && m_nDataCache != SUBSCRIBE_DATA_CACHE)
	{
	    int index = 0;   
	    // 加锁
	    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
	    
	    BaseCodeMap::iterator iterBeg = m_basecodeMap.lower_bound(dataAreaCode);
	    BaseCodeMap::iterator iterEnd = m_basecodeMap.upper_bound(dataAreaCode);
	    for (; iterBeg != iterEnd; ++iterBeg)
	    {
	        if (!iterBeg->second.first.compare(baseCode))
	        {
	            index = iterBeg->second.second;
	            break;
	        }
	    }

	    if (iterBeg == iterEnd)
	    {
	        LOG_ERROR("not found basecode[%s]", baseCode.c_str());
	        return false;
	    }

	    OrganComIdItor it = m_organcomVec[index]->second.begin();
	    for (; it != m_organcomVec[index]->second.end(); ++it)
	    {
			communityList.push_back(*it);
	    }
	}
	else
	{
		int nRet = 0;
    	servicedb db(DB_NUM0, false);

		string organCode = "";
		vector<long> organIds;

		//查询organCode
		nRet = db.getOrganCodeByOrganId(organId,organCode);
		if(nRet != SYS_ERR_SUCCESS || organCode.empty())
		{
			LOG_ERROR("get organ_code fail nRet=[%d] organCode=[%s]",nRet,organCode.c_str());
			return false;
		}

		//根据organCode查询本级及子级organId
		nRet = db.getOrganIdsByOrganCode(organCode,organIds);
		if(nRet != SYS_ERR_SUCCESS || organIds.empty())
		{
			LOG_ERROR("get organIds fail nRet=[%d] organIds.size=[%d]",nRet,organIds.size());
			return false;
		}

		//根据organId列表查询CommunityId列表
		nRet = db.getCommunityIdsByOrganIds(organIds,communityList);
		if(nRet != SYS_ERR_SUCCESS || communityList.empty())
		{
			LOG_ERROR("get communityIds fail nRet=[%d] communityList.size=[%d]",nRet,communityList.size());
			return false;
		}
	}
	
    return true;
}

void SubscribeAuth::print()
{
    // 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);

    for (BaseCodeMap::iterator it = m_basecodeMap.begin(); 
            it != m_basecodeMap.end(); ++it)
    {
        LOG_DEBUG("-------------------------------");
        LOG_DEBUG("dataarea: %s ,basecode: %s, index: %d", it->first.c_str(), it->second.first.c_str(), it->second.second);
        int index = it->second.second;

        LOG_DEBUG("organId list:");
        OrganComIdItor it2 = m_organcomVec[index]->first.begin();
        for (; it2 != m_organcomVec[index]->first.end(); ++it2)
        {
            LOG_DEBUG("    %ld", *it2);
        } 

        LOG_DEBUG("communityID list:");
        it2 = m_organcomVec[index]->second.begin();
        for (; it2 != m_organcomVec[index]->second.end(); ++it2)
        {
            LOG_DEBUG("    %ld", *it2);
        } 
    }
}
