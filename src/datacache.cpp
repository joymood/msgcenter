#include "datacache.h"
#include "publicfuc.h"
#include "ThreadLockGuard.h"
#include "datatypes.h"
#include "servicedb.h"
#include "publicIt.h"
#include "log.h"

MainDataConfigField::~MainDataConfigField()
{
	for (auto &item : mmField)
	{
		item.second.clear();
	}
	mmField.clear();
	fieldSet.clear();
}

int MainDataConfigField::AddField(const string &tablename, const string &tablefield,const string &pushfield)
{
	auto itmm = mmField.find(tablename);
	if(itmm == mmField.end())
	{
		unordered_map<string,string> mField;
		mField.insert(std::pair<string,string>(tablefield,pushfield));
		mmField.insert(std::pair<string,unordered_map<string,string> >(tablename,mField));
	}
	else
	{
		itmm->second.insert(std::pair<string,string>(tablefield,pushfield));
	}

	return 0;
}

MainDataConfigRel::~MainDataConfigRel()
{
	mRelField.clear();
}

int MainDataConfigRel::AddField(const string &reltable, const string &mainfield,const string &relfield)
{
	auto itm = mRelField.find(reltable);
	if(itm == mRelField.end())
	{
		MainRelField rfield;
		rfield.mainField = mainfield;
		rfield.relField = relfield;
		mRelField.insert(std::pair<string,MainRelField>(reltable,rfield));
	}

	return 0;
}

DataCache::~DataCache()
{
	this->Destory();
}

bool DataCache::Init()
{
	//初始化
	int ret = pthread_rwlock_init(&m_rwlock, NULL);
    if (ret != 0)
    {
        LOG_ERROR("init rwlock failed");
        return false;
    }
	
	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);
		
	int nRet = this->LoadData();
	if (nRet != SYS_ERR_SUCCESS)
	{
		return false;	
	}

	this->DcRefreshTableNameAreaCode();
	this->DcRefreshAreaCode();
	this->RefreshAS();
	return true;	
}

void DataCache::Destory()
{
	this->Clear();
	pthread_rwlock_destroy(&m_rwlock);
}

void DataCache::Clear()
{
	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);
		
	m_organIdToOrganCode.clear();
	m_communityIdToOrganId.clear();
	m_areaIdToAreaCode.clear();
	m_systemIdToMds.clear();
	m_subscribeIdToMs.clear();
	m_areaCodeToMDCA.clear();
	m_areaCodeToMDCF.clear();
	m_areaCodeToMDCR.clear();
	m_areaCodeToAreaId.clear();
	m_tableNameToAreaCode.clear();
	
	for (auto &item : m_organIdToAs)
	{
		item.second.clear();
	}
	m_organIdToAs.clear();
}


//权限相关
bool DataCache::authByOrganId(long organId)
{
    // 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);

	auto it = m_organIdToAs.find(organId);
	if(it == m_organIdToAs.end())
	{
		return false;
	}
	
	return true;
}

bool DataCache::authByCommunityId(long communityId)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
		
	auto range = m_communityIdToOrganId.equal_range(communityId);
	for(auto itrange = range.first; itrange != range.second; ++itrange)
	{		
		auto it = m_organIdToAs.find(itrange->second);
		if(it != m_organIdToAs.end())
		{
			return true;
		}
	}
	
	return false;
}

bool DataCache::authByOpts(const std::string &dataarea, const std::string &basecode, long organId, long communityId)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
		
	if(organId != 0)
	{
		auto itas = m_organIdToAs.find(organId);
		if(itas == m_organIdToAs.end())
		{
			return false;
		}

		auto itarea = m_areaCodeToAreaId.find(dataarea);
		if(itarea == m_areaCodeToAreaId.end())
		{
			return false;
		}

		auto rangeas = itas->second.equal_range(itarea->second);
		for(auto itrangeas = rangeas.first; itrangeas != rangeas.second; ++itrangeas)
		{				
			if(0 == itrangeas->second.compare(basecode))
			{
				return true;
			}
		}		
		
		return false;
	}
	else if(communityId != 0)
	{
		auto range = m_communityIdToOrganId.equal_range(communityId);
		for(auto itrange = range.first; itrange != range.second; ++itrange)
		{
			auto itas = m_organIdToAs.find(itrange->second);
			if(itas == m_organIdToAs.end())
			{
				return false;
			}

			auto itarea = m_areaCodeToAreaId.find(dataarea);
			if(itarea == m_areaCodeToAreaId.end())
			{
				return false;
			}

			auto rangeas = itas->second.equal_range(itarea->second);
			for(auto itrangeas = rangeas.first; itrangeas != rangeas.second; ++itrangeas)
			{				
				if(0 == itrangeas->second.compare(basecode))
				{
					return true;
				}
			}
			
			return false;
		}
	}

	return false;
}

bool DataCache::getSysCodesByAreaCode(const std::string &dataarea,long organId,long communityId, std::set<std::string> &syscodeList,bool bMDCA)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);

	//同为false，或同为true:
	//取走配置的数据分域则必须该分域是走配置的数据分域
	//取不走配置的数据分域则必须该分域是不走配置的数据分域
	bool bCheck = CheckMDCANoLock(dataarea);
	if(bMDCA != bCheck)
	{
		return false;
	}
		
	if(organId > 0)
	{
		auto itas = m_organIdToAs.find(organId);
		if(itas == m_organIdToAs.end())
		{
			return false;
		}
		
		auto itarea = m_areaCodeToAreaId.find(dataarea);
		if(itarea == m_areaCodeToAreaId.end())
		{
			return false;
		}
		
		auto rangeas = itas->second.equal_range(itarea->second);
		for(auto itrangeas = rangeas.first; itrangeas != rangeas.second; ++itrangeas)
		{			
			syscodeList.insert(itrangeas->second);
		}		

		return true;
	}
	else if(communityId > 0)
	{
		auto range = m_communityIdToOrganId.equal_range(communityId);
		for(auto itrange = range.first; itrange != range.second; ++itrange)
		{
			auto itas = m_organIdToAs.find(itrange->second);
			if(itas == m_organIdToAs.end())
			{
				return false;
			}

			auto itarea = m_areaCodeToAreaId.find(dataarea);
			if(itarea == m_areaCodeToAreaId.end())
			{
				return false;
			}


			auto rangeas = itas->second.equal_range(itarea->second);
			for(auto itrangeas = rangeas.first; itrangeas != rangeas.second; ++itrangeas)
			{
				syscodeList.insert(itrangeas->second);
			}		

			return true;
		}
	}
	else if(organId == 0 && communityId == 0)
	{
		auto itarea = m_areaCodeToAreaId.find(dataarea);
		if(itarea == m_areaCodeToAreaId.end())
		{
			return false;
		}

		for(auto &item : m_organIdToAs)
		{
			auto rangeas = item.second.equal_range(itarea->second);
			for(auto itrangeas = rangeas.first; itrangeas != rangeas.second; ++itrangeas)
			{
				syscodeList.insert(itrangeas->second);
			}
		}

		return true;
	}

	return false;
}

//该函数不能加锁
bool DataCache::getSysCodesByAreaCode(const std::string &dataarea, const std::vector<long> &organIds,const std::vector<long> &communityIds, std::set<std::string> &syscodeList)
{
	if(dataarea.empty())
	{
		return true;
	}
	
	if(!organIds.empty())
	{
		for(auto &organid : organIds)
		{
			getSysCodesByAreaCode(dataarea,organid,0,syscodeList);
		}
	}
	else if(!communityIds.empty())
	{
		for(auto &communityid : communityIds)
		{
			getSysCodesByAreaCode(dataarea,0,communityid,syscodeList);
		}
	}
	else if(organIds.empty() && communityIds.empty())
	{
		getSysCodesByAreaCode(dataarea,0,0,syscodeList);
	}

	return true;
}

bool DataCache::getChildIdList(long id,int idType,vector<long>& idList)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
		
	string parCode = "";
	vector<long> organIds;

	auto it = m_organIdToOrganCode.find(id);
	if(it == m_organIdToOrganCode.end())
	{
		return false;
	}

	parCode = it->second;
	for(auto item : m_organIdToOrganCode)
	{
		string &code = item.second;
		if(int64_t(code.c_str()) != int64_t(strstr(code.c_str(), parCode.c_str())))
		{
			continue;
		}

		organIds.push_back(item.first);
	}

	if(idType == FIELD_TYPE_ORGAN)
	{
		idList.swap(organIds);
	}
	else if(idType == FIELD_TYPE_COMMUNITY)
	{
		int nRet = 0;
    	servicedb db(DB_NUM0, false);

		//根据organId列表查询CommunityId列表
		nRet = db.getCommunityIdsByOrganIds(organIds,idList);
		if(nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("get communityIds fail nRet=[%d]",nRet);
			return false;
		}
	}

	if(idList.empty())
	{
		LOG_ERROR("get idList empty");
		return false;
	}

	return true;
}

//数据分域走配置
bool DataCache::CheckConfigArea(const std::string &tableName)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);

	auto it = m_tableNameToAreaCode.find(tableName);
	if( it != m_tableNameToAreaCode.end())
	{
		return true;
	}

	return false;
}

bool DataCache::CheckMDCALock(const std::string &areaCode)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
		
	auto itmdca = m_areaCodeToMDCA.find(areaCode);
	if(itmdca != m_areaCodeToMDCA.end())
	{
		return true;
	}

	return false;
}

bool DataCache::CheckMDCANoLock(const std::string &areaCode)
{
	auto itmdca = m_areaCodeToMDCA.find(areaCode);
	if(itmdca != m_areaCodeToMDCA.end())
	{
		return true;
	}

	return false;
}

bool DataCache::GetAreaCodesByTableName(const std::string &tableName, std::vector<std::string> &areacodeList)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
		
	auto rangeac = m_tableNameToAreaCode.equal_range(tableName);
	for(auto itrangeac = rangeac.first; itrangeac != rangeac.second; ++itrangeac)
	{	
		areacodeList.push_back(itrangeac->second);
	}

	return true;
}

PtrMDCA DataCache::GetPtrMDCAByAreaCode(const string &areaCode)
{	
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
		
	auto it = m_areaCodeToMDCA.find(areaCode);
	if(it != m_areaCodeToMDCA.end())
	{
		return it->second;
	}

	return PtrMDCA(nullptr);
}

PtrMDCF DataCache::GetPtrMDCFByAreaCode(const string &areaCode)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
		
	auto it = m_areaCodeToMDCF.find(areaCode);
	if(it != m_areaCodeToMDCF.end())
	{
		return it->second;
	}

	return PtrMDCF(nullptr);
}

PtrMDCR DataCache::GetPtrMDCRByAreaCode(const string &areaCode)
{
	// 加锁
    RWLockGuard lk(&m_rwlock, RWLockGuard::READ_LOCK);
		
	auto it = m_areaCodeToMDCR.find(areaCode);
	if(it != m_areaCodeToMDCR.end())
	{
		return it->second;
	}

	return PtrMDCR(nullptr);
}

int DataCache::LoadData()
{
	int nRet = SYS_ERR_SUCCESS;
	do{	
		nRet = LoadOrgan();
		if(nRet != SYS_ERR_SUCCESS)
		{
			break;
		}

		nRet = LoadOrganComRel();
		if(nRet != SYS_ERR_SUCCESS)
		{
			break;
		}

		nRet = LoadMainDataArea();
		if(nRet != SYS_ERR_SUCCESS)
		{
			break;
		}

		nRet = LoadMainDriveSystem();
		if(nRet != SYS_ERR_SUCCESS)
		{
			break;
		}

		nRet = LoadMainSubscribe();
		if(nRet != SYS_ERR_SUCCESS)
		{
			break;
		}

		nRet = LoadMainDataConfigArea();
		if(nRet != SYS_ERR_SUCCESS)
		{
			break;
		}

		nRet = LoadMainDataConfigField();
		if(nRet != SYS_ERR_SUCCESS)
		{
			break;
		}

		nRet = LoadMainDataConfigRel();
		if(nRet != SYS_ERR_SUCCESS)
		{
			break;
		}		
	}while(0);

	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Load data failed nRet=[%d]",nRet);
	}
	else
	{
		LOG_INFO("Load data succ");
	}

	return nRet;
}

int DataCache::Deal(string &tablename,::com::alibaba::otter::canal::protocol::Entry &entryMsg)
{
	::com::alibaba::otter::canal::protocol::RowChange rowChgBody;
	rowChgBody.ParseFromString(entryMsg.storevalue());
	
	int nEventtype = rowChgBody.eventtype();
	size_t nRowDatas = rowChgBody.rowdatas_size();
	
	LOG_DEBUG("Deal tablename=[%s] nEventtype=[%d]", tablename.c_str(),nEventtype);
	
	for(size_t i = 0; i < nRowDatas; ++i)
	{
		const ::com::alibaba::otter::canal::protocol::RowData& rowData = rowChgBody.rowdatas(i);
		if(0 == tablename.compare(TABLE_ORGAN))
		{
			DealOrgan(nEventtype,rowData);	
		}
		else if(0 == tablename.compare(TABLE_ORGAN_REL))
		{
			DealOrganRel(nEventtype,rowData);
		}
		else if(0 == tablename.compare(TABLE_ORGCOMREL))
		{
			DealOrganComRel(nEventtype,rowData);
		}else if(0 == tablename.compare(TABLE_MAIN_DATA_AREA))
		{
			DealMainDataArea(nEventtype,rowData);
		}
		else if(0 == tablename.compare(TABLE_MAIN_DRIVE_SYSTEM))
		{
			DealMainDriveSystem(nEventtype,rowData);
		}
		else if(0 == tablename.compare(TABLE_MAIN_SUBSCRIBE))
		{
			DealMainSubscribe(nEventtype,rowData);
		}
		else if(0 == tablename.compare(TABLE_MAIN_DATA_CONFIG_AREA))
		{
			DealMainDataConfigArea(nEventtype,rowData);
		}
		else if(0 == tablename.compare(TABLE_MAIN_DATA_CONFIG_FIELD))
		{
			DealMainDataConfigField(nEventtype,rowData);
		}
		else if(0 == tablename.compare(TABLE_MAIN_DATA_CONFIG_REL))
		{
			DealMainDataConfigRel(nEventtype,rowData);
		}
	}
}

//处理实时数据
int DataCache::DealOrgan(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	long organId = 0;
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"organ_id","organ_code","status"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("organ_id"))
			{	
				organId = ::atoll(afterColumn.value().c_str());
				bUpdate = afterColumn.updated();
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("organ_id"))
			{	
				organId = ::atoll(beforecolumn.value().c_str());
			}
		}	
	}

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshOrgan(organId,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;
}

int DataCache::DealOrganRel(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	long organId = 0;
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"organ_id","organ_code"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("organ_id"))
			{	
				organId = ::atoll(afterColumn.value().c_str());
				bUpdate = afterColumn.updated();
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("organ_id"))
			{	
				organId = ::atoll(beforecolumn.value().c_str());
			}
		}	
	}

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshOrgan(organId,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;
}

int DataCache::DealOrganComRel(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	long communityId = 0,virOrganId = 0;
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"virtua_organ_id","community_id","status"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("community_id"))
			{	
				communityId = ::atoll(afterColumn.value().c_str());
				bUpdate = afterColumn.updated();
			}
			else if(0 == strColumnName.compare("virtua_organ_id"))
			{
				virOrganId = ::atoll(afterColumn.value().c_str());
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("community_id"))
			{	
				communityId = ::atoll(beforecolumn.value().c_str());
			}
			else if(0 == strColumnName.compare("virtua_organ_id"))
			{
				virOrganId = ::atoll(beforecolumn.value().c_str());
			}
		}	
	} 

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshOrganComRel(communityId,virOrganId,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;
}

int DataCache::DealMainDataArea(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	long areaId = 0;
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"data_area_id","area_code","status"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("data_area_id"))
			{	
				areaId = ::atoll(afterColumn.value().c_str());
				bUpdate = afterColumn.updated();
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("data_area_id"))
			{
				areaId = ::atoll(beforecolumn.value().c_str());
			}
		}	 
	}

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshMainDataArea(areaId,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;
}

int DataCache::DealMainDriveSystem(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	long systemId = 0;
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"systemid","syscode","status","organ_id"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("systemid"))
			{	
				systemId = ::atoll(afterColumn.value().c_str());
				bUpdate = afterColumn.updated();
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("systemid"))
			{
				systemId = ::atoll(beforecolumn.value().c_str());
			}
		}	 
	}

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshMainDriveSystem(systemId,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;

}

int DataCache::DealMainSubscribe(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	long subscribeId = 0;
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"subscribe_id","data_area_id","organ_id","data_status","status"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("subscribe_id"))
			{	
				subscribeId = ::atoll(afterColumn.value().c_str());
				bUpdate = afterColumn.updated();
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("subscribe_id"))
			{
				subscribeId = ::atoll(beforecolumn.value().c_str());
			}
		}	 
	}

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshMainSubscribe(subscribeId,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;
}

int DataCache::DealMainDataConfigArea(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{		
	string areaCode = "";
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"area_code","table_name","table_key","organ_field","organ_field_type","relation","status"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("area_code"))
			{	
				areaCode = afterColumn.value().c_str();
				bUpdate = afterColumn.updated();
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("area_code"))
			{
				areaCode = beforecolumn.value().c_str();
			}
		}	 
	}

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshMainDataConfigArea(areaCode,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;
}

int DataCache::DealMainDataConfigField(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	string areaCode = "";
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"area_code","table_name","table_field","push_field_name","push_status","status"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("area_code"))
			{	
				areaCode = afterColumn.value().c_str();
				bUpdate = afterColumn.updated();
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("area_code"))
			{
				areaCode = beforecolumn.value().c_str();
			}
		}	 
	}

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshMainDataConfigField(areaCode,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;
}

int DataCache::DealMainDataConfigRel(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	string areaCode = "";
	bool bUpdate = false,bRefresh = false;
	static const set<string> fieldset = {"area_code","rel_table","rel_field","main_field","status"};

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			auto it= fieldset.find(strColumnName);
			if(fieldset.end() == it)
			{
				continue;
			}

			if (afterColumn.updated())
			{
				bRefresh = true;
			}
			
			if(0 == strColumnName.compare("area_code"))
			{	
				areaCode = afterColumn.value().c_str();
				bUpdate = afterColumn.updated();
			}
		}
	}
	else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			if(0 == strColumnName.compare("area_code"))
			{
				areaCode = beforecolumn.value().c_str();
			}
		}	 
	}

	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		bRefresh = true;
	}

	if(bRefresh)
	{
		string changeType = "";
		EventTypeToChangType(nEventtype,changeType);

		//刷新缓存
		RefreshMainDataConfigRel(areaCode,changeType,bUpdate);
	}
	else
	{	
		//记录日志 方便定位问题
		LOG_INFO("cache relation fields not update");
	}

	return 0;
}


//处理所有订阅--调用该函数在外面加锁
int DataCache::RefreshAS()
{
	auto startTime = publicFuc::getCurrentMs();
	
	//先清除数据
	for (auto &item : m_organIdToAs)
	{
		item.second.clear();
	}
	m_organIdToAs.clear();
		
	for(auto &it:m_subscribeIdToMs)
	{
		DcRefreshMs(it.second);	
	}

	auto endTime = publicFuc::getCurrentMs();
	
	LOG_INFO("refresh AS m_organIdToAreaSysCode.size=[%u] startTime=[%ld] endTime=[%ld] spend time=[%ldms]",m_organIdToAs.size(),startTime,endTime,endTime - startTime);
	return 0;
}

//处理单条订阅--调用该函数在外面加锁
int DataCache::DcRefreshMs(PtrMainSubscribe ptrms)
{	
	auto itArea = m_areaIdToAreaCode.find(ptrms->areaId);
	if(itArea == m_areaIdToAreaCode.end())
	{
		return -1;
	}

	auto itMds = m_systemIdToMds.find(ptrms->systemId);
	if(itMds == m_systemIdToMds.end())
	{
		return -1;
	}
	
	auto itOrgan = m_organIdToOrganCode.find(ptrms->organId);
	if(itOrgan == m_organIdToOrganCode.end())
	{
		return -1;
	}
	
	//订阅organid本级
	multimap<long,string> areaIdToSyscode;
	areaIdToSyscode.insert(std::pair<long,string>(ptrms->areaId,itMds->second.syscode));
	m_organIdToAs.insert(std::pair<long,multimap<long,string> >(ptrms->organId,areaIdToSyscode));
	
	//订阅organid子级
	std::string &parCode = itOrgan->second;
	for(auto &item : m_organIdToOrganCode)
	{	
		string &code = item.second;
		if(int64_t(code.c_str()) != int64_t(strstr(code.c_str(), parCode.c_str())))
		{
			continue;
		}
	
		auto itAs = m_organIdToAs.find(item.first);
		if(itAs == m_organIdToAs.end())
		{
			multimap<long,string> areaIdToSyscode;
			areaIdToSyscode.insert(std::pair<long,string>(ptrms->areaId,itMds->second.syscode));
			m_organIdToAs.insert(std::pair<long,multimap<long,string> >(item.first,areaIdToSyscode));
		}
		else
		{
			itAs->second.insert(std::pair<long,string>(ptrms->areaId,itMds->second.syscode));
		}
	}

	return 0;
}

int DataCache::DcRefreshAreaCode()
{
	auto before = m_areaCodeToAreaId.size();
	m_areaCodeToAreaId.clear();
	
	for(auto &item : m_areaIdToAreaCode)
	{
		m_areaCodeToAreaId.insert(std::pair<string,long>(item.second,item.first));
	}
	
	auto after = m_areaCodeToAreaId.size();
	LOG_INFO("refresh areaCodeToAreaId before=[%u] after=[%u]",before,after);
	return 0;
}


int DataCache::DcRefreshTableNameAreaCode()
{
	auto before = m_tableNameToAreaCode.size();
	m_tableNameToAreaCode.clear();
	
	for(auto &item : m_areaCodeToMDCA)
	{
		m_tableNameToAreaCode.insert(std::pair<string,string>(item.second->tableName,item.first));
	}
	
	auto after = m_tableNameToAreaCode.size();
	LOG_INFO("refresh tableNameToAreaCode before=[%u] after=[%u]",before,after);
	return 0;

}

//调用方负责加锁
int DataCache::DcRefreshFieldRel(const string &areaCode,const PtrMDCA &ptrmdca)
{	
	int oStatus = 0;
	int nRet = SYS_ERR_SUCCESS;
	servicedb db(DB_NUM2, false);

	auto itmdcf = m_areaCodeToMDCF.find(areaCode);
	if(itmdcf == m_areaCodeToMDCF.end())
	{
		PtrMDCF ptrmdcf(new MainDataConfigField);
		ptrmdcf->tableName = ptrmdca->tableName;
	
		nRet = db.DcGetMainDataConfigFieldByAreaCode(areaCode,ptrmdcf,oStatus);
		if(nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("DcGetMainDataConfigFieldByAreaCode failed nRet=[%d]",nRet);
			return nRet;
		}

		if(oStatus == 1)
		{
			//如果下发内容不包含主键，则需将主键字段主动补上
			ptrmdcf->AddField(ptrmdca->tableName, ptrmdca->tableKey,ptrmdca->tableKey);
			m_areaCodeToMDCF.insert(std::pair<string,PtrMDCF>(areaCode,ptrmdcf));
		}
	}

	if(ptrmdca->relation == AREA_CODE_REL)
	{
		auto itmdcr = m_areaCodeToMDCR.find(areaCode);
		if(itmdcr == m_areaCodeToMDCR.end())
		{
			PtrMDCR ptrmdcr(new MainDataConfigRel);
		
			nRet = db.DcGetMainDataConfigRelByAreaCode(areaCode,ptrmdcr,oStatus);
			if(nRet != SYS_ERR_SUCCESS)
			{
				LOG_ERROR("DcGetMainDataConfigRelByAreaCode failed nRet=[%d]",nRet);
				return nRet;
			}

			if(oStatus == 1)
			{
				m_areaCodeToMDCR.insert(std::pair<string,PtrMDCR>(areaCode,ptrmdcr));
			}
		}
	}
	
	return nRet;
}

int DataCache::RefreshOrgan(long organid,string &changeType,bool bUpdate)
{
	bool bNeeded = false;
	int nRet = SYS_ERR_SUCCESS,oStatus = 0;
	string oOrganCode = "";
	
	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);
	
	auto before = m_organIdToOrganCode.size();
	if(changeType == CHANGE_TYPE_ADD || changeType == CHANGE_TYPE_UPD)
	{
		nRet = DcGetOrganCodeByOrganId(organid,oOrganCode,oStatus);
		if ( nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("nRet=[%d] oStatus=[%d]",nRet,oStatus);
			return nRet;
		}		
	}
	
	auto item = m_organIdToOrganCode.find(organid);
	if(item != m_organIdToOrganCode.end())
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				item->second = oOrganCode;
				bNeeded = true;
			}
		}
		else if(changeType == CHANGE_TYPE_UPD)
		{
			/*
			if(oStatus == 0)
			{
				m_organIdToOrganCode.erase(item);
				bNeeded = true;
			}
			else if(oStatus == 1)
			{
				item->second = oOrganCode;
				bNeeded = true;			
			}
			*/
			
			//解决组织机构从有效-->无效,本次变更不推送问题
			//有效-->无效，订阅信息需要保留
			item->second = oOrganCode;
			bNeeded = true; 
			
			//organid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadOrgan();
				bNeeded = true;
			}
		}
		else if(changeType == CHANGE_TYPE_DEL)
		{
			m_organIdToOrganCode.erase(item);
			bNeeded = true;
		}		
	}
	else
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				m_organIdToOrganCode.insert(std::pair<long,string>(organid,oOrganCode));
				bNeeded = true;
			}
		}
		else if (changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 1)
			{
				m_organIdToOrganCode.insert(std::pair<long,string>(organid,oOrganCode));
				bNeeded = true;
			}

			//organid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadOrgan();
				bNeeded = true;
			}
		}
	}	

	if (bNeeded)
	{
		RefreshAS();
	}

	auto after = m_organIdToOrganCode.size();
	LOG_INFO("organid=[%ld] changeType=[%s] bUpdate=[%d] oStatus=[%d] before=[%u] after=[%u]",organid,changeType.c_str(),bUpdate,oStatus,before,after);
	return SYS_ERR_SUCCESS;
}

int DataCache::RefreshOrganComRel(long communityid,long virOrganid,string &changeType,bool bUpdate)
{
	bool bNeeded = false;
	int nRet = SYS_ERR_SUCCESS,oStatus = 0;
	long oOrganId = 0;
	map<long,int> organStatus;

	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);

	auto before = m_communityIdToOrganId.size();
	if(changeType == CHANGE_TYPE_ADD || changeType == CHANGE_TYPE_UPD)
	{
		nRet = DcGetOrganIdByCommunityId(communityid,organStatus);
		if ( nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("nRet=[%d] oStatus=[%d]",nRet,oStatus);
			return nRet;
		}		
	}
	else if(changeType == CHANGE_TYPE_DEL)
	{
		//删除时，不查库
		organStatus.insert(std::pair<long,int>(virOrganid,0));	
	}

	for(auto &oitem : organStatus)
	{
		oOrganId = oitem.first;
		oStatus = oitem.second;

		auto item = m_communityIdToOrganId.end();
		auto range = m_communityIdToOrganId.equal_range(communityid);
		for(auto itrange = range.first; itrange != range.second; ++itrange)
		{
			if(itrange->second == virOrganid)
			{
				item = itrange;
				break;
			}
		}

		//LOG_INFO("communityid=[%ld] virOrganid=[%ld]",communityid,virOrganid);
		//auto item = m_communityIdToOrganId.find(communityid);
		if(item != m_communityIdToOrganId.end())
		{
			if(changeType == CHANGE_TYPE_ADD)
			{
				if(oStatus == 1)
				{
					item->second = oOrganId;
					bNeeded = true;
				}
			}
			else if(changeType == CHANGE_TYPE_UPD)
			{
				if(oStatus == 0)
				{
					m_communityIdToOrganId.erase(item);
					bNeeded = true;
				}
				else if(oStatus == 1)
				{
					item->second = oOrganId;
					bNeeded = true;			
				}

				if(bUpdate)
				{
					LoadOrganComRel();
					bNeeded = true;
				}
			}
			else if(changeType == CHANGE_TYPE_DEL)
			{
				//LOG_INFO("xxxx communityid=[%ld] virOrganid=[%ld]",communityid,virOrganid);
				m_communityIdToOrganId.erase(item);
				bNeeded = true;
			}		
		}
		else
		{
			if(changeType == CHANGE_TYPE_ADD)
			{
				if(oStatus == 1)
				{
					m_communityIdToOrganId.insert(std::pair<long,long>(communityid,oOrganId));
					bNeeded = true;
				}
			}
			else if (changeType == CHANGE_TYPE_UPD)
			{
				if(oStatus == 1)
				{
					m_communityIdToOrganId.insert(std::pair<long,long>(communityid,oOrganId));
					bNeeded = true;
				}

				if(bUpdate)
				{
					LoadOrganComRel();
					bNeeded = true;
				}
			}
		}	
	}

	if (bNeeded)
	{
		RefreshAS();
	}

	auto after = m_communityIdToOrganId.size();
	LOG_INFO("communityid=[%ld] virOrganid=[%ld] changeType=[%s] bUpdate=[%d] before=[%u] after=[%u]",communityid,virOrganid,changeType.c_str(),bUpdate,before,after);
	return SYS_ERR_SUCCESS;	
}

int DataCache::RefreshMainDataArea(long areaid,string &changeType,bool bUpdate)
{
	bool bNeeded = false;
	int nRet = SYS_ERR_SUCCESS,oStatus = 0;
	string oAreaCode = "";

	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);

	auto before = m_areaIdToAreaCode.size();
	if(changeType == CHANGE_TYPE_ADD || changeType == CHANGE_TYPE_UPD)
	{
		nRet = DcGetAreaCodeByAreaId(areaid,oAreaCode,oStatus);
		if ( nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("nRet=[%d] oStatus=[%d]",nRet,oStatus);
			return nRet;
		}		
	}
	
	auto item = m_areaIdToAreaCode.find(areaid);
	if(item != m_areaIdToAreaCode.end())
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				item->second = oAreaCode;
				bNeeded = true;		
			}
		}
		else if(changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 0)
			{
				m_areaIdToAreaCode.erase(item);
				bNeeded = true;
			}
			else if(oStatus == 1)
			{
				item->second = oAreaCode;
				bNeeded = true;			
			}

			//areaid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadMainDataArea();
				bNeeded = true;
			}
		}
		else if(changeType == CHANGE_TYPE_DEL)
		{
			m_areaIdToAreaCode.erase(item);
			bNeeded = true;
		}		
	}
	else
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				m_areaIdToAreaCode.insert(std::pair<long,string>(areaid,oAreaCode));
				bNeeded = true;
			}
		}
		else if (changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 1)
			{
				m_areaIdToAreaCode.insert(std::pair<long,string>(areaid,oAreaCode));
				bNeeded = true;
			}

			//areaid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadMainDataArea();
				bNeeded = true;
			}
		}
	}	

	if (bNeeded)
	{
		//刷新areacode-->areaid
		DcRefreshAreaCode();
			
		RefreshAS();
	}

	auto after = m_areaIdToAreaCode.size();
	LOG_INFO("areaid=[%ld] changeType=[%s] bUpdate=[%d] oStatus=[%d] before=[%u] after=[%u]",areaid,changeType.c_str(),bUpdate,oStatus,before,after);
	return SYS_ERR_SUCCESS;	
}

int DataCache::RefreshMainDriveSystem(long systemid,string &changeType,bool bUpdate)
{
	bool bNeeded = false;
	int nRet = SYS_ERR_SUCCESS,oStatus = 0;
	MainDriveSystem mds;

	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);

	auto before = m_systemIdToMds.size();
	if(changeType == CHANGE_TYPE_ADD || changeType == CHANGE_TYPE_UPD)
	{
		nRet = DcGetMainDriveSystemBySystemId(systemid,mds,oStatus);
		if ( nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("nRet=[%d] oStatus=[%d]",nRet,oStatus);
			return nRet;
		}		
	}
	
	auto item = m_systemIdToMds.find(systemid);
	if(item != m_systemIdToMds.end())
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				item->second = mds;
				bNeeded = true;		
			}
		}
		else if(changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 0)
			{
				m_systemIdToMds.erase(item);
				bNeeded = true;
			}
			else if(oStatus == 1)
			{
				item->second = mds;
				bNeeded = true;			
			}

			//systemid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadMainDriveSystem();
				bNeeded = true;
			}
		}
		else if(changeType == CHANGE_TYPE_DEL)
		{
			m_systemIdToMds.erase(item);
			bNeeded = true;
		}		
	}
	else
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				m_systemIdToMds.insert(std::pair<long,MainDriveSystem>(systemid,mds));
				bNeeded = true;
			}
		}
		else if (changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 1)
			{
				m_systemIdToMds.insert(std::pair<long,MainDriveSystem>(systemid,mds));
				bNeeded = true;
			}

			//systemid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadMainDriveSystem();
				bNeeded = true;
			}
		}
	}	

	if (bNeeded)
	{
		RefreshAS();
	}

	auto after = m_systemIdToMds.size();
	LOG_INFO("systemid=[%ld] changeType=[%s] bUpdate=[%d] oStatus=[%d] before=[%u] after=[%u]",systemid,changeType.c_str(),bUpdate,oStatus,before,after);
	return SYS_ERR_SUCCESS;	
}

int DataCache::RefreshMainSubscribe(long subscribeid,string &changeType,bool bUpdate)
{
	bool bNeeded = false;
	int nRet = SYS_ERR_SUCCESS,oStatus = 0;
	PtrMainSubscribe ptrms(new MainSubscribe);
	
	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);

	auto before = m_subscribeIdToMs.size();
	if(changeType == CHANGE_TYPE_ADD || changeType == CHANGE_TYPE_UPD)
	{
		nRet = DcGetMainSubscribeBySubscribeId(subscribeid,ptrms,oStatus);
		if ( nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("nRet=[%d] oStatus=[%d]",nRet,oStatus);
			return nRet;
		}		
	}
	
	auto item = m_subscribeIdToMs.find(subscribeid);
	if(item != m_subscribeIdToMs.end())
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				item->second = ptrms;
				bNeeded = true;		
			}
		}
		else if(changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 0)
			{
				m_subscribeIdToMs.erase(item);
				bNeeded = true;
			}
			else if(oStatus == 1)
			{
				item->second = ptrms;
				bNeeded = true;			
			}

			//subscribeid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadMainSubscribe();
				bNeeded = true;
			}
		}
		else if(changeType == CHANGE_TYPE_DEL)
		{
			m_subscribeIdToMs.erase(item);
			bNeeded = true;
		}		
	}
	else
	{
		if(changeType == CHANGE_TYPE_ADD)
		{				
			if(oStatus == 1)
			{
				m_subscribeIdToMs.insert(std::pair<long,PtrMainSubscribe>(subscribeid,ptrms));
				bNeeded = true;
			}
		}
		else if (changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 1)
			{
				m_subscribeIdToMs.insert(std::pair<long,PtrMainSubscribe>(subscribeid,ptrms));
				bNeeded = true;
			}

			//subscribeid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadMainSubscribe();
				bNeeded = true;
			}
		}
	}	

	if (bNeeded)
	{
		RefreshAS();
	}

	auto after = m_subscribeIdToMs.size();
	LOG_INFO("subscribeid=[%ld] changeType=[%s] bUpdate=[%d] oStatus=[%d] before=[%u] after=[%u]",subscribeid,changeType.c_str(),bUpdate,oStatus,before,after);
	return SYS_ERR_SUCCESS;
}

int DataCache::RefreshMainDataConfigArea(const string &areacode,string &changeType,bool bUpdate)
{
	bool bNeeded = false;
	int nRet = SYS_ERR_SUCCESS,oStatus = 0;
	PtrMDCA ptrmdca(new MainDataConfigArea);
	
	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);

	auto before = m_areaCodeToMDCA.size();
	if(changeType == CHANGE_TYPE_ADD || changeType == CHANGE_TYPE_UPD)
	{
		nRet = DcGetMainDataConfigAreaByAreaCode(areacode,ptrmdca,oStatus);
		if ( nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("nRet=[%d] oStatus=[%d]",nRet,oStatus);
			return nRet;
		}		
	}
	
	auto item = m_areaCodeToMDCA.find(areacode);
	if(item != m_areaCodeToMDCA.end())
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				item->second = ptrmdca;
				bNeeded = true;		
			}
		}
		else if(changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 0)
			{
				m_areaCodeToMDCA.erase(item);
				bNeeded = true;
			}
			else if(oStatus == 1)
			{
				item->second = ptrmdca;
				bNeeded = true;			
			}

			//areacode由旧值更新为新值
			if(bUpdate)
			{
				LoadMainDataConfigArea();
				bNeeded = true;
			}
		}
		else if(changeType == CHANGE_TYPE_DEL)
		{
			m_areaCodeToMDCA.erase(item);
			bNeeded = true;
		}		
	}
	else
	{
		if(changeType == CHANGE_TYPE_ADD)
		{				
			if(oStatus == 1)
			{
				m_areaCodeToMDCA.insert(std::pair<string,PtrMDCA>(areacode,ptrmdca));
				bNeeded = true;
			}
		}
		else if (changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 1)
			{
				m_areaCodeToMDCA.insert(std::pair<string,PtrMDCA>(areacode,ptrmdca));
				bNeeded = true;
			}

			//subscribeid由旧值更新为新值 这种情况基本不会发生
			if(bUpdate)
			{
				LoadMainDataConfigArea();
				bNeeded = true;
			}
		}
	}	

	if (bNeeded)
	{
		DcRefreshTableNameAreaCode();

		if(oStatus == 1)
		{
			//新增或从无效变为有效，推送字段、关联表信息需同步更新
			DcRefreshFieldRel(areacode,ptrmdca);
		}
	}

	auto after = m_areaCodeToMDCA.size();
	LOG_INFO("areacode=[%s] changeType=[%s] bUpdate=[%d] oStatus=[%d] before=[%u] after=[%u]",areacode.c_str(),changeType.c_str(),bUpdate,oStatus,before,after);
	return SYS_ERR_SUCCESS;

}

int DataCache::RefreshMainDataConfigField(const string &areacode,string &changeType,bool bUpdate)
{
	bool bNeeded = false;
	int nRet = SYS_ERR_SUCCESS,oStatus = 0;
	PtrMDCF ptrmdcf(new MainDataConfigField);
	
	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);

	//查询配置的主表名
	string oTableName = "";
	auto itmdca = m_areaCodeToMDCA.find(areacode);
	if(itmdca != m_areaCodeToMDCA.end())
	{
		oTableName = itmdca->second->tableName;
	}
	ptrmdcf->tableName = oTableName;
	
	auto before = m_areaCodeToMDCF.size();
	if(changeType == CHANGE_TYPE_ADD || changeType == CHANGE_TYPE_UPD)
	{
		nRet = DcGetMainDataConfigFieldByAreaCode(areacode,ptrmdcf,oStatus);
		if ( nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("nRet=[%d] oStatus=[%d]",nRet,oStatus);
			return nRet;
		}

		//如果下发内容不包含主键，则需将主键字段主动补上
		ptrmdcf->AddField(ptrmdcf->tableName,itmdca->second->tableKey,itmdca->second->tableKey);
	}	
	
	auto item = m_areaCodeToMDCF.find(areacode);
	if(item != m_areaCodeToMDCF.end())
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				item->second = ptrmdcf;
				bNeeded = true;		
			}
		}
		else if(changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 0)
			{
				m_areaCodeToMDCF.erase(item);
				bNeeded = true;
			}
			else if(oStatus == 1)
			{
				item->second = ptrmdcf;
				bNeeded = true;			
			}

			//areacode由旧值更新为新值
			if(bUpdate)
			{
				LoadMainDataConfigField();
				bNeeded = true;
			}
		}
		else if(changeType == CHANGE_TYPE_DEL)
		{
			m_areaCodeToMDCF.erase(item);
			bNeeded = true;
		}		
	}
	else
	{
		if(changeType == CHANGE_TYPE_ADD)
		{				
			if(oStatus == 1)
			{
				m_areaCodeToMDCF.insert(std::pair<string,PtrMDCF>(areacode,ptrmdcf));
				bNeeded = true;
			}
		}
		else if (changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 1)
			{
				m_areaCodeToMDCF.insert(std::pair<string,PtrMDCF>(areacode,ptrmdcf));
				bNeeded = true;
			}

			//areacode由旧值更新为新值
			if(bUpdate)
			{
				LoadMainDataConfigField();
				bNeeded = true;
			}
		}
	}	

	auto after = m_areaCodeToMDCF.size();
	LOG_INFO("areacode=[%s] changeType=[%s] bUpdate=[%d] oStatus=[%d] before=[%u] after=[%u]",areacode.c_str(),changeType.c_str(),bUpdate,oStatus,before,after);
	return SYS_ERR_SUCCESS;

}

int DataCache::RefreshMainDataConfigRel(const string &areacode,string &changeType,bool bUpdate)
{
	bool bNeeded = false;
	int nRet = SYS_ERR_SUCCESS,oStatus = 0;
	PtrMDCR ptrmdcr(new MainDataConfigRel);
	
	// 加锁
	RWLockGuard lk(&m_rwlock, RWLockGuard::WRITE_LOCK);
	
	auto before = m_areaCodeToMDCR.size();
	if(changeType == CHANGE_TYPE_ADD || changeType == CHANGE_TYPE_UPD)
	{
		nRet = DcGetMainDataConfigRelByAreaCode(areacode,ptrmdcr,oStatus);
		if ( nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("nRet=[%d] oStatus=[%d]",nRet,oStatus);
			return nRet;
		}
	}	
	
	auto item = m_areaCodeToMDCR.find(areacode);
	if(item != m_areaCodeToMDCR.end())
	{
		if(changeType == CHANGE_TYPE_ADD)
		{
			if(oStatus == 1)
			{
				item->second = ptrmdcr;
				bNeeded = true;		
			}
		}
		else if(changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 0)
			{
				m_areaCodeToMDCR.erase(item);
				bNeeded = true;
			}
			else if(oStatus == 1)
			{
				item->second = ptrmdcr;
				bNeeded = true;			
			}

			//areacode由旧值更新为新值
			if(bUpdate)
			{
				LoadMainDataConfigRel();
				bNeeded = true;
			}
		}
		else if(changeType == CHANGE_TYPE_DEL)
		{
			m_areaCodeToMDCR.erase(item);
			bNeeded = true;
		}		
	}
	else
	{
		if(changeType == CHANGE_TYPE_ADD)
		{				
			if(oStatus == 1)
			{
				m_areaCodeToMDCR.insert(std::pair<string,PtrMDCR>(areacode,ptrmdcr));
				bNeeded = true;
			}
		}
		else if (changeType == CHANGE_TYPE_UPD)
		{
			if(oStatus == 1)
			{
				m_areaCodeToMDCR.insert(std::pair<string,PtrMDCR>(areacode,ptrmdcr));
				bNeeded = true;
			}

			//areacode由旧值更新为新值
			if(bUpdate)
			{
				LoadMainDataConfigRel();
				bNeeded = true;
			}
		}
	}	

	auto after = m_areaCodeToMDCR.size();
	LOG_INFO("areacode=[%s] changeType=[%s] bUpdate=[%d] oStatus=[%d] before=[%u] after=[%u]",areacode.c_str(),changeType.c_str(),bUpdate,oStatus,before,after);
	return SYS_ERR_SUCCESS;

}

int DataCache::LoadOrgan()
{
	int nRet = 0;
	servicedb db(DB_NUM0, false);

	nRet = db.LoadOrgan(m_organIdToOrganCode);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("LoadOrgan failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::LoadOrganComRel()
{
	int nRet = 0;
	servicedb db(DB_NUM0, false);
	
	nRet = db.LoadOrganComRel(m_communityIdToOrganId);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("LoadOrganComRel failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::LoadMainDataArea()
{
	int nRet = 0;
	servicedb db(DB_NUM0, false);

	nRet = db.LoadMainDataArea(m_areaIdToAreaCode);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("LoadMainDataArea failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::LoadMainDriveSystem()
{
	int nRet = 0;
	servicedb db(DB_NUM2, false);

	nRet = db.LoadMainDriveSystem(m_systemIdToMds);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("LoadMainDriveSystem failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::LoadMainSubscribe()
{
	int nRet = 0;
	servicedb db(DB_NUM2, false);

	nRet = db.LoadMainSubscribe(m_subscribeIdToMs);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("LoadMainSubscribe failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::LoadMainDataConfigArea()
{
	int nRet = 0;
	servicedb db(DB_NUM2, false);

	nRet = db.LoadMainDataConfigArea(m_areaCodeToMDCA);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("LoadMainDataConfigArea failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::LoadMainDataConfigField()
{
	int nRet = SYS_ERR_SUCCESS;
	servicedb db(DB_NUM2, false);

	auto startTime = publicFuc::getCurrentMs();
	for(auto &item : m_areaCodeToMDCA)
	{
		PtrMDCF ptrmdcf(new MainDataConfigField);
		ptrmdcf->tableName = item.second->tableName;

		int status = 0;
		nRet = db.DcGetMainDataConfigFieldByAreaCode(item.first,ptrmdcf,status);
		if(nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("LoadMainDataConfigField failed nRet=[%d]",nRet);
			return nRet;
		}

		if(status == 0)
		{
			continue;
		}

		//如果下发内容不包含主键，则需将主键字段主动补上
		ptrmdcf->AddField(ptrmdcf->tableName, item.second->tableKey,item.second->tableKey);
		
		m_areaCodeToMDCF.insert(std::pair<string,PtrMDCF>(item.first,ptrmdcf));
	}

	auto endTime = publicFuc::getCurrentMs();
	LOG_INFO("Load config field m_areaCodeToMDCF.size=[%u] startTime=[%ld] endTime=[%ld] spend time=[%ldms]",m_areaCodeToMDCF.size(),startTime,endTime,endTime - startTime);

	return nRet;
}

int DataCache::LoadMainDataConfigRel()
{
	int nRet = SYS_ERR_SUCCESS;
	servicedb db(DB_NUM2, false);

	auto startTime = publicFuc::getCurrentMs();
	for(auto &item : m_areaCodeToMDCA)
	{
		//首次仅加载有效的相关数据
		if(item.second->relation != AREA_CODE_REL)
		{
			continue;
		}
			
		PtrMDCR ptrmdcr(new MainDataConfigRel);

		int status = 0;
		nRet = db.DcGetMainDataConfigRelByAreaCode(item.first,ptrmdcr,status);
		if(nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("LoadMainDataConfigRel failed nRet=[%d]",nRet);
			return nRet;
		}

		if(status == 0)
		{
			continue;
		}
		
		m_areaCodeToMDCR.insert(std::pair<string,PtrMDCR>(item.first,ptrmdcr));
	}

	auto endTime = publicFuc::getCurrentMs();
	LOG_INFO("Load config field m_areaCodeToMDCR.size=[%u] startTime=[%ld] endTime=[%ld] spend time=[%ldms]",m_areaCodeToMDCR.size(),startTime,endTime,endTime - startTime);

	return nRet;
}

int DataCache::DcGetOrganCodeByOrganId(long organId,string &organCode,int &status)
{
	int nRet = 0;
	servicedb db(DB_NUM0, false);

	nRet = db.DcGetOrganCodeByOrganId(organId,organCode,status);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Get OrganCode failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::DcGetOrganIdByCommunityId(long communityId,map<long,int> &organStatus)
{
	int nRet = 0;
	servicedb db(DB_NUM0, false);

	nRet = db.DcGetOrganIdByCommunityId(communityId,organStatus);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Get OrganId failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::DcGetAreaCodeByAreaId(long areaId,string &areaCode,int &status)
{
	int nRet = 0;
	servicedb db(DB_NUM0, false);

	nRet = db.DcGetAreaCodeByAreaId(areaId,areaCode,status);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Get AreaCode failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::DcGetMainDriveSystemBySystemId(long systemId,MainDriveSystem &mds,int &status)
{
	int nRet = 0;
	servicedb db(DB_NUM2, false);

	nRet = db.DcGetMainDriveSystemBySystemId(systemId,mds,status);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Get MainDriveSystem failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::DcGetMainSubscribeBySubscribeId(long subscribeId,PtrMainSubscribe ptrms,int &status)
{
	int nRet = 0;
	servicedb db(DB_NUM2, false);

	nRet = db.DcGetMainSubscribeBySubscribeId(subscribeId,ptrms,status);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Get MainSubscribe failed nRet=[%d]",nRet);
	}

	return nRet;

}

int DataCache::DcGetMainDataConfigAreaByAreaCode(const string &areaCode,PtrMDCA ptrmdca,int &status)
{
	int nRet = 0;
	servicedb db(DB_NUM2, false);

	nRet = db.DcGetMainDataConfigAreaByAreaCode(areaCode,ptrmdca,status);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Get MainDataConfigArea failed nRet=[%d]",nRet);
	}

	return nRet;
}


int DataCache::DcGetMainDataConfigFieldByAreaCode(const string &areaCode,PtrMDCF ptrmdcf,int &status)
{
	int nRet = 0;
	servicedb db(DB_NUM2, false);

	nRet = db.DcGetMainDataConfigFieldByAreaCode(areaCode,ptrmdcf,status);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Get MainDataConfigField failed nRet=[%d]",nRet);
	}

	return nRet;
}

int DataCache::DcGetMainDataConfigRelByAreaCode(const string &areaCode,PtrMDCR ptrmdcr,int &status)
{
	int nRet = 0;
	servicedb db(DB_NUM2, false);

	nRet = db.DcGetMainDataConfigRelByAreaCode(areaCode,ptrmdcr,status);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("Get MainDataConfigRel failed nRet=[%d]",nRet);
	}

	return nRet;
}

void DataCache::EventTypeToChangType(int nEventtype, string &changeType)
{
	if(nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT)
	{
		changeType = CHANGE_TYPE_ADD;
	}else if(nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		changeType = CHANGE_TYPE_UPD;
	}else if (nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		changeType = CHANGE_TYPE_DEL;
	}
}


