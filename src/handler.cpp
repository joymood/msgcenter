#include "MqMsgSend.h"
#include "stringbuffer.h"
#include "writer.h"
#include "handler.h"
#include "publicfuc.h"
#include "ThreadLockGuard.h"
#include "datatypes.h"
#include "servicedb.h"
#include "publicIt.h"
#include "log.h"

Handler::~Handler()
{
	m_mfieldValue.clear();
	m_fieldset.clear();
	m_fieldvec.clear();
}

int Handler::Init(const string &tablename,SendMsgToMq *sendHandler)
{
	m_tablename = tablename;
	m_sendHandler = sendHandler;
}

int Handler::PushAll(const string& sysCode,const string& areaCode,long organId)
{
	//校验入参
	int nRet = SYS_ERR_PARA_INVALID;
	if(sysCode.empty() || areaCode.empty() || organId <= 0)
	{
		LOG_INFO("para invalid sysCode=[%s] areaCode=[%s] lId=[%ld]",sysCode.c_str(),areaCode.c_str(),organId);
		return nRet;
	}

	auto ptrmdca = Singleton<DataCache>::instance()->GetPtrMDCAByAreaCode(areaCode);
	auto ptrmdcf = Singleton<DataCache>::instance()->GetPtrMDCFByAreaCode(areaCode);
	if(!ptrmdca || !ptrmdcf || ptrmdca->tableName.length() <= 0 || ptrmdcf->tableName.length() <= 0 || ptrmdcf->mmField.empty())
	{
		LOG_INFO("config incomplete areaCode=[%s]",areaCode.c_str());
		return nRet;
	}

	//组装sql
	int iRet = CreateSql(ptrmdca,ptrmdcf,organId);
	if(iRet < 0)
	{
		LOG_INFO("create sql fail areaCode=[%s]",areaCode.c_str());
		return SYS_ERR_UNKNOWN;
	}


	long total = 0, curCount = 0;
	long cursor = 0, max = PUSH_HANDLE_BATCH_MAX;
	servicedb sdb(DB_NUM0, false);
	
	::com::alibaba::otter::canal::protocol::RowChange rowChgBody;

	//定向推送把数据视为插入操作
	m_nEventtype = com::alibaba::otter::canal::protocol::EventType::INSERT;
	
	do{
		curCount = 0;
		
		rowChgBody.clear_rowdatas();
		iRet = sdb.GetDataBatch(DB_NUM0,cursor,max,m_fieldvec,m_pushSql,rowChgBody);
		if (SYS_ERR_SUCCESS != iRet)
		{
			LOG_ERROR("batch fail iRet=[%d] dataList.size=[%d]",iRet,rowChgBody.rowdatas_size());
			return iRet;
		}

		if(rowChgBody.rowdatas_size() <= 0)
		{	
			//本次查询没有数据
			break;
		}

		curCount = rowChgBody.rowdatas_size();
		total += curCount;
		cursor += curCount;
		
		for(size_t i = 0; i < curCount; ++i)
		{
			const ::com::alibaba::otter::canal::protocol::RowData& rowData = rowChgBody.rowdatas(i);
			iRet = DealPushRow(ptrmdca,ptrmdcf,areaCode,sysCode,rowData);
			if(iRet != SYS_ERR_SUCCESS)
			{								
				LOG_ERROR("push all failed iRet=[%d]",iRet);
				break;
			}
		}
	}while(max > 0 && curCount == max);

	LOG_INFO("---LEAVE--- total=[%d]",total);
	return SYS_ERR_SUCCESS;

}

int Handler::CreateSql(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,long lId)
{
	std::stringstream oSql;
	m_pushSql = "";
	
	auto itField = ptrmdcf->mmField.find(ptrmdcf->tableName);
	if(itField == ptrmdcf->mmField.end() || itField->second.empty())
	{
		LOG_INFO("config incomplete");
		return -1;
	}

	std::stringstream oField;
	for(auto &item : itField->second)
	{
		oField << "," << item.first;
		m_fieldvec.push_back(item.first);	//字段值顺序
		m_fieldset.insert(item.first);		//视为有变更的字段
	}

	if(ptrmdca->organFieldType == FIELD_TYPE_ORGAN ||ptrmdca->organFieldType == FIELD_TYPE_COMMUNITY)
	{
		auto itfs = m_fieldset.find(ptrmdca->organField);
		if(itfs == m_fieldset.end() && ptrmdca->organField.length() > 0 )
		{
			oField << "," << ptrmdca->organField;
			m_fieldvec.push_back(ptrmdca->organField); //字段值顺序,机构字段需取值，确定订阅范围，自动补上
		}
	}

	//1.select
	oSql << "SELECT " << oField.str().c_str() + 1;

	//2.from
	oSql << " FROM " << ptrmdcf->tableName;

	if(ptrmdca->organFieldType == FIELD_TYPE_ORGAN || ptrmdca->organFieldType == FIELD_TYPE_COMMUNITY)
	{
		vector<long> idList;
		Singleton<DataCache>::instance()->getChildIdList(lId,ptrmdca->organFieldType,idList);
		if(idList.empty() || m_fieldvec.empty())
		{
			LOG_INFO("get childIdList is empty or fieldvec is empty");
			return -1;
		}

		string sQuery = "";
		convertToStr(idList,sQuery);

		//3.where
		oSql << " WHERE " << ptrmdca->organField << " in(" << sQuery << ")";
	}
	
	//4.order by
	oSql <<" order by " << ptrmdca->tableKey << " asc limit ?,?";
	
	m_pushSql = std::move(oSql.str());
	return 0;
	
}

int Handler::Deal(::com::alibaba::otter::canal::protocol::Entry &entryMsg)
{
	::com::alibaba::otter::canal::protocol::RowChange rowChgBody;
	rowChgBody.ParseFromString(entryMsg.storevalue());

	int nRet = SYS_ERR_SUCCESS;
	int nEventtype = rowChgBody.eventtype();
	size_t nRowDatas = rowChgBody.rowdatas_size();

	m_nEventtype = nEventtype;
	LOG_DEBUG("Deal tablename=[%s] nEventtype=[%d]", m_tablename.c_str(),m_nEventtype);
	
	for(size_t i = 0; i < nRowDatas; ++i)
	{
		const ::com::alibaba::otter::canal::protocol::RowData& rowData = rowChgBody.rowdatas(i);

		//解析数据
		ParseRow(rowData);

		//根据表名查询走配置对应的areacode列表
		vector<string> areaCodeList;
		Singleton<DataCache>::instance()->GetAreaCodesByTableName(m_tablename,areaCodeList);

		//处理数据分域
		for(auto &item : areaCodeList)
		{
			auto ptrmdca = Singleton<DataCache>::instance()->GetPtrMDCAByAreaCode(item);
			auto ptrmdcf = Singleton<DataCache>::instance()->GetPtrMDCFByAreaCode(item);
			if(!ptrmdca || !ptrmdcf || ptrmdca->tableName.length() <= 0 || ptrmdcf->tableName.length() <= 0 || ptrmdcf->mmField.empty())
			{
				LOG_INFO("config incomplete areaCode=[%s]",item.c_str());
				continue;
			}
	
			nRet = DealAreaCode(ptrmdca,ptrmdcf,item,"");
			if(nRet != SYS_ERR_SUCCESS)
			{
				if(nRet == SYS_MC_DATA_DROPED)
				{
					continue;
				}
				
				return nRet;
			}
		}
	}

	return nRet;
}

//处理定向推送行数据
int Handler::DealPushRow(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,const string &areaCode,const string &syscode,const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	int nRet = SYS_ERR_SUCCESS;
	
	//解析数据
	ParsePushRow(rowData);

	//处理数据分域
	nRet = DealAreaCode(ptrmdca,ptrmdcf,areaCode,syscode);
	
	return nRet;
}

//解析定向推送行数据
int Handler::ParsePushRow(const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	m_mfieldValue.clear();
	int nColumn = rowData.aftercolumns_size();
	for (int j = 0; j < nColumn; ++j)
	{
		const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
		std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
		
		m_mfieldValue.insert(std::pair<string,string>(strColumnName,afterColumn.value().c_str()));
	}

	return SYS_ERR_SUCCESS;
}

int Handler::ParseRow(const ::com::alibaba::otter::canal::protocol::RowData& rowData)
{
	m_fieldset.clear();
	m_mfieldValue.clear();
	
	if(m_nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 ||m_nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
	{
		int nColumn = rowData.aftercolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &afterColumn = rowData.aftercolumns(j);
			std::string strColumnName = publicFuc::toLower(afterColumn.name().c_str());
			
			if (afterColumn.updated())
			{
				m_fieldset.insert(strColumnName);
			}

			m_mfieldValue.insert(std::pair<string,string>(strColumnName,afterColumn.value().c_str()));
		}
	}
	else if (m_nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
	{
		int nColumn = rowData.beforecolumns_size();
		for (int j = 0; j < nColumn; ++j)
		{
			const ::com::alibaba::otter::canal::protocol::Column &beforecolumn = rowData.beforecolumns(j);
			std::string strColumnName = publicFuc::toLower(beforecolumn.name().c_str());

			m_mfieldValue.insert(std::pair<string,string>(strColumnName,beforecolumn.value().c_str()));

		}	 
	}

	return 0;
}

int Handler::DealAreaCode(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,const string &areaCode,const string &syscode)
{	
	int nRet = SYS_ERR_SUCCESS;
	if(areaCode.empty())
	{
		LOG_WARN("areaCode is empty");
		return nRet;
	}

	long id = 0, msgOrganId = 0;
	std::set<std::string> syscodeList;
	
	auto it = m_mfieldValue.find(ptrmdca->organField);
	if( it != m_mfieldValue.end())
	{
		id = ::atoll(it->second.c_str());
	}

	if(syscode.empty())
	{
		if(ptrmdca->organFieldType == FIELD_TYPE_ORGAN)
		{
			msgOrganId = id;
			Singleton<DataCache>::instance()->getSysCodesByAreaCode(areaCode,id,0,syscodeList,true);
		}
		else if(ptrmdca->organFieldType == FIELD_TYPE_COMMUNITY)
		{
			Singleton<DataCache>::instance()->getSysCodesByAreaCode(areaCode,0,id,syscodeList,true);
		}
		else
		{
			Singleton<DataCache>::instance()->getSysCodesByAreaCode(areaCode,0,0,syscodeList,true);
		}
	}
	else
	{
		syscodeList.insert(syscode);
	}

	if(syscodeList.empty())
	{
		LOG_DEBUG("syscodeList is empty areaCode=[%s]",areaCode.c_str());
		return nRet;
	}

	if(ptrmdca->organFieldType == FIELD_TYPE_COMMUNITY)
	{
		//查询虚拟组织机构id
		m_sendHandler->GetVirtualOrganId(id, msgOrganId);
	}
	
	string changeType = "";
	Singleton<DataCache>::instance()->EventTypeToChangType(m_nEventtype,changeType);
	
	rapidjson::Document doc;
	rapidjson::Document::AllocatorType& allocator = doc.GetAllocator();
	rapidjson::Value jsRow(rapidjson::kObjectType);

	//组包body
	auto iRet = PackMessageRowData(ptrmdca,ptrmdcf,areaCode,allocator,jsRow);
	if(iRet < 0)
	{
		LOG_INFO("the monitored fields not update areaCode=[%s] iRet=[%d]",areaCode.c_str(),iRet);
		return SYS_MC_DATA_DROPED;	
	}
	
	for(auto &item : syscodeList)
	{
		//组json包
		string &&strJson = PackMessage(areaCode,item,changeType,ptrmdca,allocator,jsRow);

		//发送json包
		nRet = SendMessage(item, areaCode,id, strJson);
		if(nRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("send message failed nRet=[%d] areaCode=[%s] syscode=[%s]",nRet,areaCode.c_str(),item.c_str());
			return nRet;
		}	
	}
	
	return nRet;
}

string Handler::PackMessage(const string &areaCode,const string &baseCode,const string &changeType,PtrMDCA &ptrmdca,rapidjson::Document::AllocatorType& allocator, rapidjson::Value &jsRow)
{
	rapidjson::Value root(rapidjson::kObjectType);
	rapidjson::Value jsData(rapidjson::kArrayType);

	jsData.PushBack(jsRow, allocator);
	
	// 添加根节点
    root.AddMember("baseCode"  , baseCode.c_str(), allocator);
    root.AddMember("dataArea"  , areaCode.c_str(), allocator);
    root.AddMember("changeID"  , m_keyPushName.c_str(), allocator);
    root.AddMember("changeType", changeType.c_str(), allocator);
	root.AddMember("data"	   , jsData, allocator);
	
	rapidjson::StringBuffer buffer;
	rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
	root.Accept(writer);

	return buffer.GetString();
}


int Handler::PackMessageRowData(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,const string &areaCode,rapidjson::Document::AllocatorType& allocator, rapidjson::Value &jsRow)
{	
	int nRet = -1;
	for(auto &itemMMField : ptrmdcf->mmField)
	{		
		if(m_nEventtype == com::alibaba::otter::canal::protocol::EventType::INSERT
	 	 ||m_nEventtype == com::alibaba::otter::canal::protocol::EventType::UPDATE)
		{
			if(0 == itemMMField.first.compare(ptrmdca->tableName))
			{
				//主表字段
				for(auto &item : itemMMField.second)
				{					
					auto itFieldValue = m_mfieldValue.find(item.first);
					if(itFieldValue == m_mfieldValue.end())
					{
						continue;
					}

					auto itField = m_fieldset.find(item.first);
					if(itField != m_fieldset.end())
					{
						nRet = 0;
					}

					if(0 == item.first.compare(ptrmdca->tableKey))
					{
						m_keyPushName = item.second;
					}

					if(ptrmdcf->fieldSet.find(item.first) != ptrmdcf->fieldSet.end())
					{
						continue;
					}
					
					jsRow.AddMember(item.second.c_str(), itFieldValue->second.c_str(), allocator);
				}
				
			}
			else
			{
				if(ptrmdca->relation == AREA_CODE_REL)
				{
					//关联表 字段
					auto iRet = PackMessageRelTable(ptrmdca,ptrmdcf,areaCode,itemMMField.first,allocator,jsRow);
					if(iRet != SYS_ERR_SUCCESS)
					{
						//查询失败关联表字段值置为空推送
						for(auto &item : itemMMField.second)
						{
							jsRow.AddMember(item.second.c_str(), "", allocator);
						}
					}	
				}
			}
		}
		else if(m_nEventtype == com::alibaba::otter::canal::protocol::EventType::DELETE)
		{
			if(0 == itemMMField.first.compare(ptrmdca->tableName))
			{
				vector<string> fieldVec;
				fieldVec.push_back(ptrmdca->tableKey); 		//主键id
				fieldVec.push_back(ptrmdca->organField);	//机构id

				for(auto &field : fieldVec)
				{
					auto itm = itemMMField.second.find(field);
					if(itm == itemMMField.second.end())
					{
						continue;
					}

					auto itFieldValue = m_mfieldValue.find(itm->first);
					if(itFieldValue == m_mfieldValue.end())
					{
						continue;
					}

					if(0 == field.compare(ptrmdca->tableKey))
					{
						m_keyPushName = itm->second;
					}

					nRet = 0; //删除操作所有字段视为有变更
					jsRow.AddMember(itm->second.c_str(), itFieldValue->second.c_str(), allocator);
				}				
			}	
		}
	}

	if(jsRow.Empty())
	{
		LOG_INFO("jsRow is empty.");
		nRet = -2;
	}

	if(nRet == 0)
	{		
		//获取当前系统时间
		string changeTime = publicFuc::getCurrentTime();
		jsRow.AddMember("changeTime", changeTime.c_str(),allocator);
	}
	
	return nRet;
}

int Handler::PackMessageRelTable(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,const string &areaCode,const string &relTable,rapidjson::Document::AllocatorType& allocator, rapidjson::Value &jsRow)
{
	int nRet = SYS_ERR_UNKNOWN;
	auto ptrmdcr = Singleton<DataCache>::instance()->GetPtrMDCRByAreaCode(areaCode);
	if(!ptrmdcr)
	{
		LOG_WARN("not found ptrmcdcr areaCode=[%s]",areaCode.c_str());
		return nRet;
	}

	auto itmdcr = ptrmdcr->mRelField.find(relTable);
	if(itmdcr == ptrmdcr->mRelField.end())
	{
		LOG_WARN("not found rel table =[%s]",relTable.c_str());
		return nRet;
	}

	//主表 关联字段值
	auto itFieldValue = m_mfieldValue.find(itmdcr->second.mainField);
	if(itFieldValue == m_mfieldValue.end())
	{
		LOG_WARN("not found field value mainField=[%s]",itmdcr->second.mainField.c_str());
		return nRet;
	}

	//关联表，需推送字段列表
	auto itmdcf = ptrmdcf->mmField.find(relTable);
	if(itmdcf == ptrmdcf->mmField.end() || itmdcf->second.count(relTable) > 0)
	{
		LOG_WARN("not found relTable field");
		return nRet;
	}

	vector<string> fieldvec;
	std::stringstream oField;
	for(auto &item : itmdcf->second)
	{
		oField << "," << item.first;
		fieldvec.push_back(item.first);
	}

	//组sql
	std::stringstream oSql;
	oSql << "SELECT " << oField.str().c_str() + 1;
	oSql << " FROM " << relTable;
	oSql << " WHERE " << itmdcr->second.relField << " = " << itFieldValue->second << " LIMIT 0,1";

	//获取数据
	map<string, string> mValue;
	servicedb sdb(DB_NUM0, false);
	nRet = sdb.GetDataBySql(DB_NUM0,oSql.str(),fieldvec,mValue);
	if(nRet != SYS_ERR_SUCCESS)
	{
		LOG_WARN("GetDataBySql failed");
		return nRet;
	}

	for(auto &item : itmdcf->second)
	{
		auto itValue = mValue.find(item.first);
		if(itValue != mValue.end())
		{
			jsRow.AddMember(item.second.c_str(), itValue->second.c_str(), allocator);
		}
		else
		{
			jsRow.AddMember(item.second.c_str(), "", allocator);
		}
	}
	
	return nRet;
}

//发送数据
int Handler::SendMessage(const string& strBaseCode, const string& strDataArea, long msgOrganId, const string& strJsonMsg)
{	
	return m_sendHandler->SendJsonMsgToMq(strBaseCode, strDataArea, msgOrganId,strJsonMsg);
}

