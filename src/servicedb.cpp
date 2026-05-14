#include <unistd.h>  
#include "publicfuc.h"
#include "servicedb.h"
#include "readersWriterData.h"
#include "log.h"


TReadersWriterData<MapBaseCodeList > g_mapBaseCode;
TReadersWriterData<vecIDList > g_vOrganIdList;
TReadersWriterData<vecIDList > g_vCommIdList;

using namespace std;
using namespace multidb;

// 连接数据库
servicedb::servicedb(int dbid, bool recon):m_dbid(dbid)
{
    m_connect = NULL;
    m_connect = MySQLDBPool::GetMySQLPool()->GetConnectionTimeOut(m_dbid);

    if(NULL == m_connect)
    {
        LOG_WARN("servicedb dbid[%d] size[%d]",m_dbid, MySQLDBPool::GetMySQLPool()->Size(m_dbid));
		return;
    }

    m_connect->setAutoCommit(true);
    return;
}

servicedb::~servicedb()
{
	if (m_connect != NULL)
	{
    	MySQLDBPool::GetMySQLPool()->FreeConnection(m_dbid, m_connect);
	}
    return;
}

// 检查数据库连接有效性
void servicedb::chkDbConn()
{
    if(!m_connect->isValid())
    {
        m_connect->reconnect();
        m_connect->setSchema(szDbSchema);
        m_connect->setAutoCommit(true);
    }
    return;
}

void servicedb::vecIdsToQueryString(const vector<long> &vecIds, string &sQuery)
{
	int flag = 0;

	for(auto it = vecIds.begin(); it != vecIds.end(); ++it)
	{
		stringstream ss;
		string sid = "";
		ss<<*it;
		ss>>sid;
		if(0 == flag)
		{
			sQuery = "(" + sid;
		}
		else
		{
			sQuery += "," + sid;
		}
		flag++;
	}
	
	if(0 != sQuery.length())
	{
		sQuery += ")";
	}

	return;
}

// 数据过滤使用的函数begin
// 查询数据订阅表插入到map中
int servicedb::LoadBaseCode()
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    MapBaseCodeList &mapBaseCode = g_mapBaseCode.getWriterData();
    mapBaseCode.clear();

    // 业务处理
    try
    {
        // 查询数据订阅表
        proxStream poxstrm;
		poxstrm.m_pstmt = m_connect->prepareStatement("select distinct a.area_code, c.syscode "
                                                      "  from main_data_area a, main_subscribe b, main_drive_system c "
                                                      " where a.data_area_id = b.data_area_id "
                                                      "   and b.systemid = c.systemid "
                                                      "   and b.status = 1 and b.data_status = 1 and a.status = 1 and c.status = 1 ");
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
            string strDataArea = poxstrm.m_res->getString(1); // 数据分域编码
            string strBaseCode = poxstrm.m_res->getString(2); // 系统编码

            MapBaseCodeList::size_type iCount = mapBaseCode.count(strDataArea);
            if (iCount == 0)
            {
                // 如果dataArea不存在，插入记录
                mapBaseCode.insert(make_pair(strDataArea, strBaseCode));
            }
            else
            {
                // 如果dataArea已存在
                MapBaseCodeList::iterator iterBeg = mapBaseCode.lower_bound(strDataArea);
                MapBaseCodeList::iterator iterEnd = mapBaseCode.upper_bound(strDataArea);
                // 遍历dataArea对应的baseCode列表,存在则标识已存在,不做处理
                bool bFindFlag = false;
                while (iterBeg != iterEnd)
                {
                    if (strBaseCode.compare(iterBeg++->second) == 0)
                    {
                        bFindFlag = true;
                        break;
                    }
                }
                // 查询不存在, 插入到map中
                if (bFindFlag == false)
                {
                    mapBaseCode.insert(make_pair(strDataArea, strBaseCode));
                }
            }
        }
        // 交换读写缓冲区数据
		g_mapBaseCode.swap();
    }
    catch (SQLException& e)
    {
		LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
		LOG_ERROR("unknown exception! return");
        return -1;
    }
    return 0;
}

int servicedb::LoadBaseCodeMap(SubscribeAuth::BaseCodeMap &basecodeMap)
{
    // 检查数据库连接
    if (!isValid())
    {
        LOG_ERROR("connection is invalid.");
        return -1;
    }

    basecodeMap.clear();

    // 业务处理
    try
    {
        // 查询数据订阅表
        proxStream poxstrm;
        std::string sql = "select distinct a.area_code, c.syscode "
                      "  from main_data_area a, main_subscribe b, main_drive_system c "
                      " where a.data_area_id = b.data_area_id "
                      "   and b.systemid = c.systemid ";
                      "   and b.status = 1 and b.data_status = 1 and a.status = 1 and c.status = 1 ";
        LOG_INFO("sql = [%s]", sql.c_str());
        poxstrm.m_pstmt = m_connect->prepareStatement(sql);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
            string strDataArea = poxstrm.m_res->getString(1); // 数据分域编码
            string strBaseCode = poxstrm.m_res->getString(2); // 系统编码

            // basecode对应组织机构列表索引初始化为0
            pair<string, int> pairBaseCode(strBaseCode, 0);
            basecodeMap.insert(make_pair(strDataArea, pairBaseCode));
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception! return");
        return -1;
    }

    LOG_INFO("basecodeMap.size = [%d]", basecodeMap.size());
    return 0;
}

int servicedb::loadLocationCodeMap(SubscribeAuth::LocationCodeMap & locationCodeMap)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return -1;
    }
    
    locationCodeMap.clear();

    try
    {
        string sql = "select distinct syscode,location_code from main_drive_system a, main_subscribe b "
                     "where a.systemid = b.systemid and b.status = 1 and b.data_status = 1 and a.status  = 1 and length(b.location_code) > 0"; 
        proxStream poxstrm;
        //LOG_INFO("sql = [%s]", sql.c_str());
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        while (poxstrm.m_res->next())
        {
            string strBaseCode     = poxstrm.m_res->getString(1); // 系统编码
            string strLocationCode = poxstrm.m_res->getString(2); // 常住地编码

            // basecode对应组织机构列表索引初始化为0
            pair<string, string> pairLocationCode(strBaseCode, strLocationCode);
            locationCodeMap.insert(pairLocationCode);
        }
        
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception! return");
        return -1;
    }
    
    return 0;

}

int servicedb::loadDirectPushList(SubscribeAuth::DirectPushList & directPushList)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }
    
    directPushList.clear();

    try
    {
        string strSql = "select distinct subscribe_id,direct_push_time,organ_id,systemid,data_area_id from main_subscribe"
            " where status = 1 and data_status = 1 and direct_push_flag = 1";
        
        proxStream poxstrm;
        //LOG_INFO("sql = [%s]", strSql.c_str());
        poxstrm.m_pstmt = m_connect->prepareStatement(strSql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        while (poxstrm.m_res->next())
        {
            directPushInfo info;
            
            info.subscribeId = poxstrm.m_res->getInt(1);
            info.pushTime = poxstrm.m_res->getInt(2);
			info.organId = poxstrm.m_res->getInt(3);

			long organId = 0;
            long systemId = poxstrm.m_res->getInt(4);
            if (SYS_ERR_SUCCESS != getBaseCodeById(systemId, info.baseCode,organId))
            {
                LOG_ERROR("get basecode fail systemId=[%ld]", systemId);
                continue;
            }
			
            long areaId = poxstrm.m_res->getInt(5);
            if (SYS_ERR_SUCCESS != getDataAreaCodeById(areaId, info.areaCode))
            {
                LOG_ERROR("get data area code fail areaId=[%ld]", areaId);
                continue;
            }

            directPushList.push_back(info);
        }
        
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("directPushList.size=[%d]", directPushList.size());
    return SYS_ERR_SUCCESS;
}


//缓存加载逻辑	
int servicedb::LoadOrgan(unordered_map<long,string> &organIdToOrganCode)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }

	//先清空数据
    organIdToOrganCode.clear();
	
    try
    {
    	proxStream poxstrm;
        string sql = "select DISTINCT a.ORGAN_ID,a.organ_code "
					 "from organ_rel a left join organ b on a.ORGAN_ID = b.ORGAN_ID "
					 "where b.STATUS = 1";
        
        LOG_INFO("exce sql=[%s]", sql.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	long organid = poxstrm.m_res->getInt(1);
			string organCode = poxstrm.m_res->getString(2);

			organIdToOrganCode.insert(std::pair<long,string>(organid,organCode));
        }
        
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("organIdToOrganCode.size=[%d]", organIdToOrganCode.size());
    return SYS_ERR_SUCCESS;
}

int servicedb::LoadOrganComRel(unordered_multimap<long,long> &communityIdToOrganId)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }

	//先清空数据
    communityIdToOrganId.clear();
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT DISTINCT COMMUNITY_ID,virtua_organ_id FROM organ_com_rel WHERE status = 1";
        
        LOG_INFO("exce sql=[%s]", sql.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	long communityId = poxstrm.m_res->getInt(1);
			long virtuaOrganId = poxstrm.m_res->getInt(2);

			communityIdToOrganId.insert(std::pair<long,long>(communityId,virtuaOrganId));
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("communityIdToOrganId.size=[%d]", communityIdToOrganId.size());
    return SYS_ERR_SUCCESS;
}

int servicedb::LoadMainDataArea(unordered_map<long,string> &areaIdToAreaCode)
{
	sql::Connection *connect = multidb::MySQLDBPool::GetMySQLPool()->GetConnection(DB_NUM2);
	if(NULL == connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}
	connect->setAutoCommit(true);

	//先清空数据
    areaIdToAreaCode.clear();
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT data_area_id,area_code FROM main_data_area WHERE status = 1";
        
        LOG_INFO("exce sql=[%s]", sql.c_str());
        
		poxstrm.m_pstmt = connect->prepareStatement(sql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	long areaId = poxstrm.m_res->getInt(1);
			string areaCode = poxstrm.m_res->getString(2);

			areaIdToAreaCode.insert(std::pair<long,string>(areaId,areaCode));
        }     
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("areaIdToAreaCode.size=[%d]", areaIdToAreaCode.size());
    return SYS_ERR_SUCCESS;
}

int servicedb::LoadMainDriveSystem(unordered_map<long,MainDriveSystem> &systemIdToMds)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }

	//先清空数据
    systemIdToMds.clear();
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT systemid,syscode,organ_id FROM  main_drive_system WHERE status = 1";
        
        LOG_INFO("exce sql=[%s]", sql.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	MainDriveSystem mds;
			mds.systemId = poxstrm.m_res->getInt(1);
			mds.syscode = poxstrm.m_res->getString(2);
			mds.organId = poxstrm.m_res->getInt(3);
			
			systemIdToMds.insert(std::pair<long,MainDriveSystem>(mds.systemId,mds));
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("systemIdToMds.size=[%d]", systemIdToMds.size());
    return SYS_ERR_SUCCESS;
}

int servicedb::LoadMainSubscribe(unordered_map<long,PtrMainSubscribe> &subscribeIdToMs)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }

	//先清空数据
    subscribeIdToMs.clear();
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT subscribe_id,data_area_id,systemid,organ_id FROM main_subscribe WHERE data_status = 1 and  status= 1";
        
        LOG_INFO("exce sql=[%s]", sql.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	long subscribeId = 0;
        	PtrMainSubscribe ptr(new MainSubscribe);

			subscribeId = poxstrm.m_res->getInt(1);
			ptr->areaId = poxstrm.m_res->getInt(2);
			ptr->systemId = poxstrm.m_res->getInt(3);
			ptr->organId = poxstrm.m_res->getInt(4);
						
			subscribeIdToMs.insert(std::pair<long,PtrMainSubscribe>(subscribeId,ptr));
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("subscribeIdToMs.size=[%d]", subscribeIdToMs.size());
    return SYS_ERR_SUCCESS;
}

int servicedb::LoadMainDataConfigArea(unordered_map<string,PtrMDCA> &areaCodeToMDCA)
{
	if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }

	//先清空数据
    areaCodeToMDCA.clear();
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT area_code,table_name,table_key,organ_field,organ_field_type,relation FROM main_data_config_area WHERE status = 1";
        
        LOG_INFO("exce sql=[%s]", sql.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	string areaCode = "";
        	PtrMDCA ptr(new MainDataConfigArea);

			areaCode = poxstrm.m_res->getString(1);
			ptr->tableName = publicFuc::toLower(poxstrm.m_res->getString(2));
			ptr->tableKey = publicFuc::toLower(poxstrm.m_res->getString(3));
			ptr->organField = publicFuc::toLower(poxstrm.m_res->getString(4));
			ptr->organFieldType = poxstrm.m_res->getInt(5);
			ptr->relation = poxstrm.m_res->getInt(6);
			
			areaCodeToMDCA.insert(std::pair<string,PtrMDCA>(areaCode,ptr));
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("areaCodeToMDCA.size=[%d]", areaCodeToMDCA.size());
    return SYS_ERR_SUCCESS;
}

int servicedb::DcGetOrganCodeByOrganId(long organId,string &organCode,int &status)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }
	
    try
    {
    	proxStream poxstrm;
        string sql = "select DISTINCT a.ORGAN_ID,a.organ_code,b.STATUS "
					 "from organ_rel a left join organ b on a.ORGAN_ID = b.ORGAN_ID "
					 "where a.ORGAN_ID = ?";
        
        LOG_INFO("exce sql=[%s] a.ORGAN_ID=[%ld]", sql.c_str(),organId);
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setInt(1,organId);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	long tmpOrganid = poxstrm.m_res->getInt(1);
			organCode = poxstrm.m_res->getString(2);
			status = poxstrm.m_res->getInt(3);
        }
        
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("organId=[%ld] organCode=[%s] status=[%d]", organId,organCode.c_str(),status);
    return SYS_ERR_SUCCESS;
}

int servicedb::DcGetOrganIdByCommunityId(long communityId,map<long,int> &organStatus)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT DISTINCT COMMUNITY_ID,virtua_organ_id,status FROM organ_com_rel WHERE COMMUNITY_ID = ?";
        
        LOG_INFO("exce sql=[%s] COMMUNITY_ID=[%ld]", sql.c_str(),communityId);
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setInt(1,communityId);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	long tmpCommunityId = poxstrm.m_res->getInt(1);
			long organId = poxstrm.m_res->getInt(2);
			int status = poxstrm.m_res->getInt(3);

			organStatus.insert(std::pair<long,int>(organId,status));
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("communityId=[%ld] organStatus.size=[%d] ", communityId,organStatus.size());
    return SYS_ERR_SUCCESS;
}

int servicedb::DcGetAreaCodeByAreaId(long areaId,string &areaCode,int &status)
{
	sql::Connection *connect = multidb::MySQLDBPool::GetMySQLPool()->GetConnection(DB_NUM2);
	if(NULL == connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}
	connect->setAutoCommit(true);
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT data_area_id,area_code,status FROM main_data_area WHERE data_area_id = ?";
        
        LOG_INFO("exce sql=[%s] areaId=[%ld]", sql.c_str(),areaId);
        
		poxstrm.m_pstmt = connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setInt(1,areaId);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
        	long tmpAreaId = poxstrm.m_res->getInt(1);
			areaCode = poxstrm.m_res->getString(2);
			status = poxstrm.m_res->getInt(3);
		}
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("areaId=[%ld] areaCode=[%s] status=[%d]",areaId,areaCode.c_str(),status);
    return SYS_ERR_SUCCESS;
}

int servicedb::DcGetMainDriveSystemBySystemId(long systemId,MainDriveSystem &mds,int &status)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT systemid,syscode,organ_id,status FROM  main_drive_system WHERE systemid = ?";
        
        LOG_INFO("exce sql=[%s]", sql.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setInt(1,systemId);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
			mds.systemId = poxstrm.m_res->getInt(1);
			mds.syscode = poxstrm.m_res->getString(2);
			mds.organId = poxstrm.m_res->getInt(3);
			status = poxstrm.m_res->getInt(4);
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("systemId=[%ld] syscode=[%s] organId=[%ld] status=[%d]", systemId,mds.syscode.c_str(),mds.organId,status);
    return SYS_ERR_SUCCESS;

}

int servicedb::DcGetMainSubscribeBySubscribeId(long subscribeId,PtrMainSubscribe &ptrms,int &status)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }
	
	int tdata_status = 0,tstatus = 0;
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT subscribe_id,data_area_id,systemid,organ_id,data_status,status FROM main_subscribe WHERE subscribe_id = ? ";
        
        LOG_INFO("exce sql=[%s] subscribe_id=[%ld]", sql.c_str(),subscribeId);
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setInt(1,subscribeId);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {			
			long tmpSubscribeId = poxstrm.m_res->getInt(1);
			ptrms->areaId = poxstrm.m_res->getInt(2);
			ptrms->systemId = poxstrm.m_res->getInt(3);
			ptrms->organId = poxstrm.m_res->getInt(4);

			tdata_status = poxstrm.m_res->getInt(5);
			tstatus = poxstrm.m_res->getInt(6);
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

	if(tdata_status == 1 && tstatus == 1 )
	{
		status = 1;
	}
	
    LOG_INFO("subscribeId=[%ld] areaId=[%ld] systemId=[%ld] organId=[%ld] status=[%d]", subscribeId,ptrms->areaId,ptrms->systemId,ptrms->organId,status);
    return SYS_ERR_SUCCESS;
}


int servicedb::DcGetMainDataConfigAreaByAreaCode(const string &areaCode,PtrMDCA &ptrmdca,int &status)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }
	
	int tdata_status = 0,tstatus = 0;
	
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT table_name,table_key,organ_field,organ_field_type,relation,status FROM main_data_config_area WHERE area_code = ? ";
        
        LOG_INFO("exce sql=[%s] area_code=[%s]", sql.c_str(),areaCode.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setString(1,areaCode);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {	
			ptrmdca->tableName = publicFuc::toLower(poxstrm.m_res->getString(1));
			ptrmdca->tableKey = publicFuc::toLower(poxstrm.m_res->getString(2));
			ptrmdca->organField = publicFuc::toLower(poxstrm.m_res->getString(3));
			ptrmdca->organFieldType = poxstrm.m_res->getInt(4);
			ptrmdca->relation = poxstrm.m_res->getInt(5);
			status = poxstrm.m_res->getInt(6);
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }
	
    LOG_INFO("areaCode=[%s] tableName=[%s] tableKey=[%s] organField=[%s] organFieldType=[%d] relation=[%d] status=[%d]", 
    		areaCode.c_str(),ptrmdca->tableName.c_str(),ptrmdca->tableKey.c_str(),ptrmdca->organField.c_str(),ptrmdca->organFieldType,ptrmdca->relation,status);
    return SYS_ERR_SUCCESS;

}

int servicedb::DcGetMainDataConfigFieldByAreaCode(const string &areaCode,PtrMDCF ptrmdcf,int &status)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }
		
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT table_name,table_field,push_field_name,push_status FROM main_data_config_field WHERE area_code = ? and status = 1";
        
        LOG_INFO("exce sql=[%s] area_code=[%s]", sql.c_str(),areaCode.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setString(1,areaCode);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {	
        	string table_name = "", table_field = "";
			table_name = publicFuc::toLower(poxstrm.m_res->getString(1));
			table_field = publicFuc::toLower(poxstrm.m_res->getString(2));
			
        	ptrmdcf->AddField(table_name,table_field,poxstrm.m_res->getString(3));
			
			if(0 == poxstrm.m_res->getInt(4) && 0 == ptrmdcf->tableName.compare(table_name))
			{	
				//监控变化，但字段内容不推送
				ptrmdcf->fieldSet.insert(table_field);
			}		
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

	if(ptrmdcf->mmField.count(ptrmdcf->tableName) > 0)
	{
		status = 1;
	}
	
    LOG_INFO("areaCode=[%s] tableName=[%s] tableCount=[%u] status=[%d]", areaCode.c_str(),ptrmdcf->tableName.c_str(),ptrmdcf->mmField.size(),status);
    return SYS_ERR_SUCCESS;

}

int servicedb::DcGetMainDataConfigRelByAreaCode(const string &areaCode,PtrMDCR ptrmdcr,int &status)
{
    if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }
		
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT rel_table,main_field,rel_field FROM main_data_config_rel WHERE area_code = ? and status = 1";
        
        LOG_INFO("exce sql=[%s] area_code=[%s]", sql.c_str(),areaCode.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setString(1,areaCode);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {	
        	string rel_table = "",main_field = "", rel_field = "";
			rel_table = publicFuc::toLower(poxstrm.m_res->getString(1));
			main_field = publicFuc::toLower(poxstrm.m_res->getString(2));
			rel_field = publicFuc::toLower(poxstrm.m_res->getString(3));
				
        	ptrmdcr->AddField(rel_table,main_field,rel_field);
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

	if(!ptrmdcr->mRelField.empty())
	{
		status = 1;
	}
	
    LOG_INFO("areaCode=[%s] relCount=[%u] status=[%d]", areaCode.c_str(),ptrmdcr->mRelField.size(),status);
    return SYS_ERR_SUCCESS;

}

int servicedb::LoadMainDataConfigField(const string &areaCode,unordered_map<string,unordered_map<string,string> > &mmField)
{
	if(!isValid())
    {
        LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
    }

	//先清空数据
	for (auto &item : mmField)
	{
		item.second.clear();
	}
	mmField.clear();
			
    try
    {
    	proxStream poxstrm;
        string sql = "SELECT table_name,table_field,push_field_name FROM main_data_config_field WHERE area_code = ? and status = 1";
        
        LOG_INFO("exce sql=[%s] area_code=[%s]", sql.c_str(),areaCode.c_str());
        
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setString(1, areaCode);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
			string tablename = publicFuc::toLower(poxstrm.m_res->getString(1));
			
			auto it = mmField.find(tablename);
			if(it == mmField.end())
			{
				string table_field = "";
				unordered_map<string,string> mField;

				table_field = publicFuc::toLower(poxstrm.m_res->getString(2));
				mField.insert(std::pair<string,string>(table_field,poxstrm.m_res->getString(3)));
				mmField.insert(std::pair<string,unordered_map<string,string> >(tablename,mField));
			}
			else
			{
				it->second.insert(std::pair<string,string>(poxstrm.m_res->getString(2),poxstrm.m_res->getString(3)));
			}
        }     
    }
    catch (SQLException& e)
    {
        LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception!");
        return SYS_DB_QUERY_UNKNOWERR;
    }

    LOG_INFO("mmField.size=[%d]", mmField.size());
    return SYS_ERR_SUCCESS;

}

int servicedb::GetDataBatch(int db, long cursor, long max,const vector<string> &fieldvec,const string &sql,::com::alibaba::otter::canal::protocol::RowChange& rowChgBody)
{
	if(!isValid())
	{
		LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
	}

	if(cursor < 0 || max <= 0 || fieldvec.empty() || sql.length() <= 0)
	{
		LOG_ERROR("para invalid cursor=[%ld] max=[%ld] fieldvec.size=[%d] sql=[%s]",cursor,max,fieldvec.size(),sql.c_str());
		return SYS_ERR_PARA_INVALID;
	}
				
	try
	{
		proxStream poxstrm;
		
		LOG_INFO("exce sql=[%s] cursor=[%ld] max=[%ld]", sql.c_str(),cursor,max);
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setInt(1, cursor);
		poxstrm.m_pstmt->setInt(2, max);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		while (poxstrm.m_res->next())
		{
			::com::alibaba::otter::canal::protocol::RowData *pRowData = rowChgBody.add_rowdatas();
			for(size_t i = 0; i < fieldvec.size(); ++i)
			{
				::com::alibaba::otter::canal::protocol::Column *pColumn = pRowData->add_aftercolumns();
				pColumn->set_name(fieldvec[i]);
				pColumn->set_value(poxstrm.m_res->getString(i + 1));
			}
			
		}	  
	}
	catch (SQLException& e)
	{
		LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception!");
		return SYS_DB_QUERY_UNKNOWERR;
	}

	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] rowData.size=[%ld]",cursor,max,rowChgBody.rowdatas_size());
	return SYS_ERR_SUCCESS;
}

int servicedb::GetDataBySql(int db,const string &sql,const vector<string> &fieldvec, map<string,string> &mValue)
{
	if(!isValid())
	{
		LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
	}

	if(fieldvec.empty() || sql.length() <= 0)
	{
		LOG_ERROR("para invalid fieldvec.size=[%d] sql=[%s]",fieldvec.size(),sql.c_str());
		return SYS_ERR_PARA_INVALID;
	}
				
	try
	{
		proxStream poxstrm;
		
		LOG_INFO("exce sql=[%s]", sql.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		while (poxstrm.m_res->next())
		{
			for(size_t i = 0; i < fieldvec.size(); ++i)
			{
				mValue.insert(std::pair<string,string>(fieldvec[i],poxstrm.m_res->getString(i + 1)));
			}		
		}	  
	}
	catch (SQLException& e)
	{
		LOG_ERROR("errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception!");
		return SYS_DB_QUERY_UNKNOWERR;
	}

	LOG_INFO("LEAVE mValue.size=[%d]",mValue.size());
	return SYS_ERR_SUCCESS;
}


// 查询数据订阅表中相关的organ_id集合
int servicedb::LoadOrganIdList()
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

	std::vector<long> vecOrganIds;
	if(SYS_ERR_SUCCESS != this->getAllSubOrganId(vecOrganIds))
	{
		LOG_ERROR("getAllSubOrganId error");
		return -1;
	}

	if(vecOrganIds.empty())
	{
		return 0;
	}

    vecIDList &vOrganIdList = g_vOrganIdList.getWriterData();
    vOrganIdList.clear();

    try
    {
		std::stringstream oSql;
		oSql << "select organ_code from organ_rel where organ_id in(-1";
		for(size_t i = 0; i < vecOrganIds.size(); ++i)
		{
			oSql << ", " << vecOrganIds[i];
		}
		oSql << ")";

        // 查询订阅表获取organ_code
		string strSql = oSql.str();
        proxStream poxstrm;
        poxstrm.m_pstmt = m_connect->prepareStatement(strSql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
            string strOrganCode = poxstrm.m_res->getString(1);
            if (strOrganCode.length() > 0)
            {
                // 根据organCode模糊查询自身及旗下organId集合
                vecIDList subOrganIdList;
                int iRet = GetAllOrgIdListByOrgCode(strOrganCode, subOrganIdList);
                if (iRet < 0)
                {
                    LOG_ERROR("GetAllOrgIdListByOrgCode error[%d]", iRet);
                    return -1;
                }

                // 子集合存放到大集合中
                if (subOrganIdList.size() > 0)
                {
                    // 遍历每个子集合organid，并判断在大集合对应的organid是否存在
                    for (vecIDList::iterator it = subOrganIdList.begin(); it != subOrganIdList.end(); ++it)
                    {
                        vecIDList::iterator itFind = find(vOrganIdList.begin(), vOrganIdList.end(), *it);
                        if (itFind != vOrganIdList.end())
                        {
                            // 已存在,不进行任何处理
                        }
                        else
                        {
                            // 不存在,则插入到大集合中
                            vOrganIdList.push_back(*it);
                        }
                    }
                }
            }
        }
        // 写入完成后，转换为读缓冲区
        g_vOrganIdList.swap();
    }
    catch (SQLException& e)
    {
        LOG_ERROR("select db  errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("select db unknown exception! return");
        return -1;
    }
    return 0;
}

// 根据organcode模糊查询自身及旗下所有organId集合
int servicedb::GetAllOrgIdListByOrgCode(const string& sOrganCode, vecIDList &vIdList)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    vIdList.clear();

    try
    {
        string strSql = "select distinct organ_id from organ_rel where organ_code like '" + sOrganCode + "%%' ";

        proxStream poxstrm;
        poxstrm.m_pstmt = m_connect->prepareStatement(strSql.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        while (poxstrm.m_res->next())
        {
            vIdList.push_back(poxstrm.m_res->getInt(1));
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("select db  errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("select db unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询community_id集合，通过 organ_com_rel 表中记录进行过滤
int servicedb::LoadCommunityIdList()
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}


    vecIDList &vCommIdList = g_vCommIdList.getWriterData();
    vCommIdList.clear();

    // 循环查询获取数据
    vecIDList& vOrganIdList = g_vOrganIdList.getReaderData();
    vecIDList::iterator it = vOrganIdList.begin();
    int iCount = vOrganIdList.size();
    for (int i = 0; i < iCount; ++i)
    {
        proxStream  commPoxstrm;
        try
        {
            commPoxstrm.m_pstmt = m_connect->prepareStatement("select community_id from organ_com_rel where virtua_organ_id = ? ");
            commPoxstrm.m_pstmt->setInt(1, vOrganIdList[i]);
            commPoxstrm.m_res = commPoxstrm.m_pstmt->executeQuery();
            while (commPoxstrm.m_res->next())
            {
                int iCommunityId = commPoxstrm.m_res->getInt(1);
                vCommIdList.push_back(iCommunityId);
            }
        }
        catch (SQLException& e)
        {
            LOG_ERROR("selectdb errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
            return -1;
        }
        catch (...)
        {
            LOG_ERROR("selectdb unknown exception! return");
            return -1;
        }
    }
    g_vCommIdList.swap();
    return 0;
}

// 获取baseCode、areaCode对应的Organid集合(包括自身及其下属机构）
int servicedb::GetOrganIdList(const string& sBaseCode, const string& sAreaCode, vecIDList& vecOrganIdList)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}
	
	int iRet = SYS_DB_QUERY_FAILED;
	vector<long> organIds;
	set<string> organCodes;

	// 容器清空
    vecOrganIdList.clear();

	iRet = getOrganIdsByBaseCodeAreaCode(DB_NUM2,sBaseCode,sAreaCode,organIds);
	if(iRet != SYS_ERR_SUCCESS)
	{
		LOG_ERROR("iRet=[%d] organIds.size=[%d]", iRet, organIds.size());
		return -1;
	}

	if(!organIds.empty())
	{
		iRet = getOrganCodesByOrganIds(DB_NUM0,organIds,organCodes);
		if(iRet != SYS_ERR_SUCCESS)
		{
			LOG_ERROR("iRet=[%d] organCodes.size=[%d]", iRet, organCodes.size());
			return -1;
		}	
	}
	
    try
    {       
		string strOrganCode = "";
		for(auto it = organCodes.begin(); it != organCodes.end(); ++it)
		{
			if ((*it).length() > 0)
            {
                strOrganCode = *it + "%";
				
				// 根据organCode模糊查询organId集合(自身及下属子节点)
                proxStream subPoxstrm;
                subPoxstrm.m_pstmt = m_connect->prepareStatement("select distinct organ_id from organ_rel where organ_code like ? ");
                subPoxstrm.m_pstmt->setString(1, strOrganCode.c_str());
                subPoxstrm.m_res = subPoxstrm.m_pstmt->executeQuery();
                while (subPoxstrm.m_res->next())
                {
                    int iOrganId = subPoxstrm.m_res->getInt(1);
                    vecOrganIdList.push_back(iOrganId);
                }
            }	
		}
		
    }
    catch (SQLException& e)
    {
        LOG_ERROR("select db  errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("select db unknown exception! return");
        return -1;
    }

	LOG_INFO("LEAVE baseCode=[%s] areaCode=[%s] vecOrganIdList.size=[%d]",sBaseCode.c_str(),sAreaCode.c_str(),vecOrganIdList.size());
    return 0;
}

// 查询community_id集合，通过 organ_com_rel 表中记录进行过滤
int servicedb::QueryCommunityIdList(vecIDList& vOrganIdList, vecIDList& vCommIdList)
{
    string sQueryIn;
    proxStream  commPoxstrm;
    
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}


    vCommIdList.clear();
    vecIdsToQueryString(vOrganIdList, sQueryIn);

    try
    {
        string queryStr = "select community_id from organ_com_rel where virtua_organ_id in" + sQueryIn;

        //LOG_DEBUG("QueryCommunityIdList querystr: %s", queryStr.c_str());
        
        commPoxstrm.m_pstmt = m_connect->prepareStatement(queryStr.c_str());
        commPoxstrm.m_res = commPoxstrm.m_pstmt->executeQuery();
        while (commPoxstrm.m_res->next())
        {
            int iCommunityId = commPoxstrm.m_res->getInt(1);
            vCommIdList.push_back(iCommunityId);
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("selectdb errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("selectdb unknown exception! return");
        return -1;
    }
            
    return 0;
}
// 数据过滤使用的函数end


// 业务查询函数begin
// 查询组织机构表
int servicedb::QueryOrganInf(const int iOrganId, stuOrganTab& stuOrganInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
    	string sql_name = "select name from organ where organ_id = ? ";

		LOG_INFO("excel sql_name=[%s] organ_id=[%d]", sql_name.c_str(),iOrganId);
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement(sql_name.c_str());
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iOrganId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuOrganInf.organ_id = iOrganId;                 // 组织机构标识
            stuOrganInf.name = poxstrm.m_res->getString(1);  // 公司名称
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select organ not find [%d]", iOrganId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select organ errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select organ unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询实体组织机构表(tb_uhome_organ)
int servicedb::QueryTbUhomeOrganInf(const int iOrganId, stuTbUhomeOrganTab& stuTbUhomOrganInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select address, tel, description, tax_code, tax_person_code from tb_uhome_organ"
                                                      " where organ_id = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iOrganId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if(poxstrm.m_res->next())
        {
            stuTbUhomOrganInf.organ_id = iOrganId;                           // 组织机构标识
            stuTbUhomOrganInf.address  = poxstrm.m_res->getString(1);        // 公司地址
            stuTbUhomOrganInf.tel = poxstrm.m_res->getString(2);             // 联系电话
            stuTbUhomOrganInf.description = poxstrm.m_res->getString(3);     // 企业描述
            stuTbUhomOrganInf.tax_code = poxstrm.m_res->getString(4);        // 纳税编码
            stuTbUhomOrganInf.tax_person_code = poxstrm.m_res->getString(5); // 纳税人识别号
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select tb_uhome_organ not find [%d]", iOrganId);
            return -1;
        }
    }
    catch(SQLException& e)
    {
        LOG_ERROR("Select tb_uhome_organ errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch(...)
    {
        LOG_ERROR("Select tb_uhome_organ unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询项目信息表(tb_uhome_community)
int servicedb::QueryTbUhomeCommunity(const int iCommunityId, stuTbUhomeCommunityTab& stuTbUhomeCommunityInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select organ_id, name, py_sname, address, status, build_time, take_over_begin_time, first_join_date, "
                                                            " total_area, build_area, description, charge_type, region, update_time, community_type, custom_area_id,e_community_id,province,city,region,street "
                                                       " from tb_uhome_community where community_id = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iCommunityId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuTbUhomeCommunityInf.community_id = iCommunityId;                        // 项目ID
            stuTbUhomeCommunityInf.organ_id = poxstrm.m_res->getInt(1);                // 项目所属组织机构
            stuTbUhomeCommunityInf.name = poxstrm.m_res->getString(2);                 // 项目名称
            stuTbUhomeCommunityInf.py_sname = poxstrm.m_res->getString(3);             // 项目拼音名称
            stuTbUhomeCommunityInf.address = poxstrm.m_res->getString(4);              // 地址
            stuTbUhomeCommunityInf.status = poxstrm.m_res->getInt(5);                  // 状态
            stuTbUhomeCommunityInf.build_time = poxstrm.m_res->getString(6);           // 开始创建时间
            stuTbUhomeCommunityInf.take_over_begin_time = poxstrm.m_res->getString(7); // 竣工时间
            stuTbUhomeCommunityInf.first_join_date = poxstrm.m_res->getString(8);      // 入伙时间
            stuTbUhomeCommunityInf.total_area = poxstrm.m_res->getString(9);           // 占地总面积
            stuTbUhomeCommunityInf.build_area = poxstrm.m_res->getString(10);          // 建筑总面积
            stuTbUhomeCommunityInf.description = poxstrm.m_res->getString(11);         // 描述
            stuTbUhomeCommunityInf.charge_type = poxstrm.m_res->getInt(12);            // 收费方式ID
            stuTbUhomeCommunityInf.region = poxstrm.m_res->getInt(13);                 // 机构所属地区
            stuTbUhomeCommunityInf.update_time = poxstrm.m_res->getString(14);         // 更新时间
            stuTbUhomeCommunityInf.community_type = poxstrm.m_res->getString(15);      // 项目业态编码
            stuTbUhomeCommunityInf.custom_area_id = poxstrm.m_res->getInt(16);         // 第三方自定义区域ID
            stuTbUhomeCommunityInf.thirdCommunityId = poxstrm.m_res->getString(17);    // 第三方项目id           
            stuTbUhomeCommunityInf.province = poxstrm.m_res->getInt(18);               // 省
            stuTbUhomeCommunityInf.city = poxstrm.m_res->getInt(19);                   // 市
            stuTbUhomeCommunityInf.region = poxstrm.m_res->getInt(20);                 // 区
            stuTbUhomeCommunityInf.street = poxstrm.m_res->getInt(21);                 // 街道
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select tb_uhome_community not find [%d]", iCommunityId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select tb_uhome_community errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select tb_uhome_community unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询第三方项目ID(tb_uhome_community)
int servicedb::QueryThirdCommunityId(const int iCommunityId, string& thirdCommunityId)
{
	// 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select e_community_id from tb_uhome_community where community_id = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iCommunityId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            thirdCommunityId = poxstrm.m_res->getString(1);    // 第三方项目id           
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select tb_uhome_community not find [%d]", iCommunityId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select tb_uhome_community errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select tb_uhome_community unknown exception! return");
        return -1;
    }
	
    return 0;
}

// 查询项目和组织机构信息表(organ_com_rel)
int servicedb::QueryOrganComRelInf(const int iCommunityId, stuOrganComRelTab& stuOrganComRelInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select virtua_organ_id, organ_id, status from organ_com_rel where community_id = ?");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iCommunityId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuOrganComRelInf.virtua_organ_id = poxstrm.m_res->getInt(1); // 项目所属组织机构编码
            stuOrganComRelInf.organ_id = poxstrm.m_res->getInt(2);        // 组织机构父节点
            stuOrganComRelInf.status = poxstrm.m_res->getInt(3);
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select organ_com_rel not find [%d]", iCommunityId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select organ_com_rel errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select organ_com_rel unknown exception! return");
        return -1;
    }
    return 0;
}


// 查询虚拟组织机构id(organ_com_rel)
int servicedb::QueryVirtualOrganId(const long iCommunityId, long& iVirtualOrganId)
{
	// 检查数据库连接
	if (!isValid())
	{
		LOG_ERROR("connection is invalid.");
		return -1;
	}

	proxStream poxstrm;
	try
	{
		// 拼接查询SQL
		poxstrm.m_pstmt = m_connect->prepareStatement("select virtua_organ_id from organ_com_rel where community_id = ? and status = 1 limit 0,1");
		// 设置查询参数
		poxstrm.m_pstmt->setInt(1, iCommunityId);
		// 执行语句
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		// 只查询一笔记录
		if (poxstrm.m_res->next())
		{
			iVirtualOrganId = poxstrm.m_res->getInt(1); //虚拟组织机构id
		}
		else
		{
			// 查询不存在
			LOG_DEBUG("Select organ_com_rel not find [%d]", iCommunityId);
			return -1;
		}
	}
	catch (SQLException& e)
	{
		LOG_ERROR("Select organ_com_rel errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
		return -1;
	}
	catch (...)
	{
		LOG_ERROR("Select organ_com_rel unknown exception! return");
		return -1;
	}
	
	return 0;
}

// 查询项目对应的thirdId map
int servicedb::QueryOrganThirdIdMap(const std::vector<long>& idList, std::map<long,string>& mThird)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
	string sQuery = "";
	string sql_name = "";
	
    try
    {
    	sql_name = "select ORGAN_ID,E_ORGAN_ID from organ WHERE ORGAN_ID in ";
			
    	vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		//LOG_INFO("sql_name=[%s]",sql_name.c_str());
		
		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return -1;
		}
		
        poxstrm.m_pstmt = m_connect->prepareStatement(sql_name.c_str());
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{
			long organId = poxstrm.m_res->getInt(1);

			string eOrganId = "";
			eOrganId = poxstrm.m_res->getString(2);

			mThird.insert(std::pair<long,string>(organId,eOrganId));
		}
		
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select ORGAN_ID errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select ORGAN_ID unknown exception!");
        return -1;
    }

	if(mThird.empty())
	{
		// 查询不存在
		LOG_DEBUG("Select not find mThird.size=[%d]", mThird.size());
		return -1;
	}
			
    return 0;
}

// 查询组织机构关系表(Organ_rel)
int servicedb::QueryOrganRelInf(const int iOrganId, stuOrganRelTab& stuOrganRelInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select organ_code, par_id from organ_rel where organ_id = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iOrganId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuOrganRelInf.organ_id = iOrganId;                      // 组织机构标识
            stuOrganRelInf.organ_code = poxstrm.m_res->getString(1); // 组织机构编码
            stuOrganRelInf.par_id = poxstrm.m_res->getInt(2);        // 父节点id
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select organ_rel not find [%d]", iOrganId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select organ_rel errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select organ_rel unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询区域对应位置表()
int servicedb::QueryAreaPositionInf(const int iCommunityId, const int iPositionId, stuAreaPositionTab& stuAreaPositionInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select area_id from tb_uhome_area_position "
                                                       "where community_id = ? and position_id = ? and status = 1 ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iCommunityId);
        poxstrm.m_pstmt->setInt(2, iPositionId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuAreaPositionInf.area_id = poxstrm.m_res->getInt(1); // 区域ID
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select tb_uhome_area_position not find [%d][%d]", iCommunityId, iPositionId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select tb_uhome_area_position errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select tb_uhome_area_position unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询楼栋信息(tb_uhome_build)
int servicedb::QueryBuildInf(const int iBuildId, stuTbUhomeBuildTab& stuTbUhomeBuildInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select community_id  from tb_uhome_build where build_id = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iBuildId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuTbUhomeBuildInf.community_id = poxstrm.m_res->getInt(1); // 小区标识
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select tb_uhome_build not find [%d]", iBuildId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select tb_uhome_build errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select tb_uhome_build unknown exception! return");
        return -1;
    }
    return 0;

}

// 查询人员信息表(person)
int servicedb::QueryPersonInf(const int iPersonId, stuPersonTab& stuPersonInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select gender, card_nbr, person_type, person_birthday, person_work_phone, card_type from person "
                                                       "where person_id = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iPersonId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuPersonInf.person_id = iPersonId;                           // 自然人ID 
            stuPersonInf.gender = poxstrm.m_res->getInt(1);               // 性别
            stuPersonInf.card_nbr = poxstrm.m_res->getString(2);          // 证件号码
            stuPersonInf.person_type = poxstrm.m_res->getString(3);       // 人员类别
            stuPersonInf.person_birthday = poxstrm.m_res->getString(4);   // 自然人生日
            stuPersonInf.person_work_phone = poxstrm.m_res->getString(5); // 工作电话
            stuPersonInf.card_type = poxstrm.m_res->getInt(6);            // 证件类型
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select person not find [%d]", iPersonId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select person errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select person unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询客户信息表(customer)
int servicedb::QueryCustomerInf(const int iCustId, stuCustomerTab& stuCustomerInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select community_id, person_id, user_id, cust_name, cust_phone, contact_phone, households_addr, email, cust_desc, cust_code "
														" ,sex,certi_nbr,cust_pub_type,birthday,cust_work_phone "
													  ", strategy_type, ecology_type, province, city, region, business_state, company_type, taxpayer_id, job, qualification "
                                                        "from customer where cust_id = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iCustId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuCustomerInf.community_id = poxstrm.m_res->getInt(1);       // 小区ID
            stuCustomerInf.person_id = poxstrm.m_res->getInt(2);          // 自然人ID
            stuCustomerInf.user_id = poxstrm.m_res->getInt(3);            // 用户标识
            stuCustomerInf.cust_name = poxstrm.m_res->getString(4);       // 用户名称
            stuCustomerInf.cust_phone = poxstrm.m_res->getString(5);      // 用户手机号码
            stuCustomerInf.contact_phone = poxstrm.m_res->getString(6);   // 联系人电话
            stuCustomerInf.households_addr = poxstrm.m_res->getString(7); // 户籍住址
            stuCustomerInf.email = poxstrm.m_res->getString(8);           // 邮箱
            stuCustomerInf.cust_desc = poxstrm.m_res->getString(9);       // 备注
            stuCustomerInf.cust_code = poxstrm.m_res->getString(10);      // 客户编码
            stuCustomerInf.sex = poxstrm.m_res->getInt(11);               // 性别
            stuCustomerInf.certi_nbr = poxstrm.m_res->getString(12);      // 证件号码
            stuCustomerInf.cust_pub_type = poxstrm.m_res->getString(13);  // 客户类型
            stuCustomerInf.birthday = poxstrm.m_res->getString(14);       // 生日
            stuCustomerInf.cust_work_phone = poxstrm.m_res->getString(15);// 工作电话
			stuCustomerInf.strategy_type  = poxstrm.m_res->getInt(16);               //
			stuCustomerInf.ecology_type   = poxstrm.m_res->getInt(17);               //
			stuCustomerInf.province       = poxstrm.m_res->getInt(18);               //
			stuCustomerInf.city           = poxstrm.m_res->getInt(19);               //
			stuCustomerInf.region         = poxstrm.m_res->getInt(20);               //
			stuCustomerInf.business_state = poxstrm.m_res->getInt(21);               //
			stuCustomerInf.company_type = poxstrm.m_res->getString(22);//
			stuCustomerInf.taxpayer_id = poxstrm.m_res->getString(23);
			stuCustomerInf.job = poxstrm.m_res->getString(24);
			stuCustomerInf.qualification = poxstrm.m_res->getInt(25);
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select customer not find [%d]", iCustId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select customer errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select customer unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询企业客户额外信息
int servicedb::queryCustExtInf(const int& c_id, stuCustExtTab& stuCustExtInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("QueryCustomerInf: connection is invalid.");
		return SYS_DB_DISCONNECT;
	}

    proxStream poxstrm;

    try
    {
        string sql = "select industry, credit_code, registered_addr, establish_date from cust_ext where c_id = ?";
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, c_id);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuCustExtInf.industry       = poxstrm.m_res->getString(1);       // 所属行业
            stuCustExtInf.creditCode     = poxstrm.m_res->getString(2);       // 统一社会信用代码
            stuCustExtInf.registeredAddr = poxstrm.m_res->getString(3);       // 注册地址
            stuCustExtInf.establishDate  = poxstrm.m_res->getString(4);       // 成立日期
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select cust_ext not find [%d]", c_id);
            return SYS_DB_QUERY_NOTFOUND;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select customer errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return SYS_DB_QUERY_FAILED;
    }
    catch (...)
    {
        LOG_ERROR("Select customer unknown exception! return");
        return SYS_DB_QUERY_UNKNOWERR;
    }
    return SYS_ERR_SUCCESS;
}

// 查询职位名称
int servicedb::QueryJobTitle(const int iJobId, stuJobTitleTab& stuJobTitleInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select job_name from org_jobtitle_rel where status = 1 and jobid = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iJobId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuJobTitleInf.jobname = poxstrm.m_res->getString(1); // 职位名称
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("Select jobtitle not find [%d]", iJobId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("Select jobtitle errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("Select jobtitle unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询客户房屋关系表(cust_house_rel)
int servicedb::QueryCustHouseRel(const int iRelId, stuCustHouseRelTab& stuCustHouseRelInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        // 拼接查询SQL
        poxstrm.m_pstmt = m_connect->prepareStatement("select community_id, cust_id, organ_id from cust_house_rel where cust_house_rel_id = ? ");
        // 设置查询参数
        poxstrm.m_pstmt->setInt(1, iRelId);
        // 执行语句
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        // 只查询一笔记录
        if (poxstrm.m_res->next())
        {
            stuCustHouseRelInf.community_id = poxstrm.m_res->getInt(1); // 小区ID
            stuCustHouseRelInf.cust_id = poxstrm.m_res->getInt(2);      // 客户ID
            stuCustHouseRelInf.organ_id = poxstrm.m_res->getInt(3);     // 虚拟小区ID
        }
        else
        {
            // 查询不存在
            LOG_DEBUG("select cust_house_rel not find [%d]", iRelId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("cust_house_rel errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询车场信息: tb_uhome_parking_place
int servicedb::QueryParkingPlace(const long iParkingPlaceId, stuParkingPlaceInfoTab& stuParkingPlaceInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        poxstrm.m_pstmt = m_connect->prepareStatement("select community_id from tb_uhome_parking_place where place_id = ? ");
        poxstrm.m_pstmt->setInt64(1, iParkingPlaceId);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if (poxstrm.m_res->next())
        {
            stuParkingPlaceInf.community_id = poxstrm.m_res->getInt(1);
        }
        else
        {
            LOG_DEBUG("select tb_uhome_parking_place not find [%d]", iParkingPlaceId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("tb_uhome_parking_place errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception! return");
        return -1;
    }
    return 0;
}

// 查询区域信息
int servicedb::QueryTbUhomeArea(const long iAreaId, stuTbUhomeAreaTab& stuAreaInf)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        poxstrm.m_pstmt = m_connect->prepareStatement("select community_id from tb_uhome_area where area_id = ? ");
        poxstrm.m_pstmt->setInt64(1, iAreaId);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if (poxstrm.m_res->next())
        {
            stuAreaInf.community_id = poxstrm.m_res->getInt(1);
        }
        else
        {
            LOG_DEBUG("select tb_uhome_area iAreaId=[%ld] not find", iAreaId);
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("tb_uhome_area errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception! return");
        return -1;
    }
    return 0;
}

// 根据楼栋id和单元名称获取单元id
int servicedb::QueryUnitIdByBuildIdName(const long iBuildId, const string &strUnitName, long &iUnitId)
{
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return -1;
	}

    proxStream poxstrm;
    try
    {
        poxstrm.m_pstmt = m_connect->prepareStatement("select sid from tb_uhome_build_unit where build_sid = ? and unit_name = ? ");
        poxstrm.m_pstmt->setInt64(1, iBuildId);
        poxstrm.m_pstmt->setString(2, strUnitName);
        poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if (poxstrm.m_res->next())
        {
            iUnitId = poxstrm.m_res->getInt(1);
        }
        else
        {
            LOG_DEBUG("select tb_uhome_build_unit iBuildId=[%ld] not find", iBuildId);
            iUnitId = 0;
            return -1;
        }
    }
    catch (SQLException& e)
    {
        LOG_ERROR("tb_uhome_build_unit errorCode=[%d] errorMsg=[%s]", e.getErrorCode(), e.what());
        return -1;
    }
    catch (...)
    {
        LOG_ERROR("unknown exception! return");
        return -1;
    }
    return 0;
}

// 根据车位id获取客户id
int servicedb::QueryCustIdByParkingId(long iParkingId, long &iCustId)
{
	int iRet = SYS_ERR_FAILED;
	long iCustHouseRelId = 0;
	iCustId = 0;
	
	iRet = getCustHouseRelIdByParkingId(DB_NUM0,iParkingId,iCustHouseRelId);
	if (SYS_ERR_SUCCESS != iRet || iCustHouseRelId <= 0L)
	{
		LOG_ERROR("get fail iRet=[%d] iCustHouseRelId=[%d]",iRet,iCustHouseRelId);
		return -1;
	}
	
	iRet = getCustIdByCustHouseRelId(DB_NUM0,iCustHouseRelId,iCustId);
	if (SYS_ERR_SUCCESS != iRet || iCustId <= 0L)
	{
		LOG_ERROR("get fail iRet=[%d] iCustId=[%d]",iRet,iCustId);
		return -1;
	}

	return 0;
}

//获取一个一级物业
int servicedb::getOneTopOrganId(string& organIds,int& organId)
{
	string strSql = "";
	proxStream poxstrm;

	sql::Connection *pSqlLink = multidb::MySQLDBPool::GetMySQLPool()->GetConnection(DB_NUM0);

    // 检查数据库连接
	if (pSqlLink == 0)
    {
    	LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
	}
	
	try
	{
		strSql = "select organ_id from organ_rel where organ_id in " + organIds + " order by length(organ_code) asc limit 0,1";
		LOG_INFO("sql=[%s]", strSql.c_str());
		
		poxstrm.m_pstmt = pSqlLink->prepareStatement(strSql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();	
		while(poxstrm.m_res->next())
		{			
			organId = poxstrm.m_res->getInt(1);
		}		
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]", e.getErrorCode(),e.what());		
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM0, pSqlLink);
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("error ");
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM0, pSqlLink);
		return SYS_DB_QUERY_UNKNOWERR;
	}
	multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM0, pSqlLink);
	
	return SYS_ERR_SUCCESS;
}

//根据系统编码获取一级物业
int servicedb::getTopOrganIdBybaseCode(string& baseCode,int& organId)
{
	std::string strSql = "";
	proxStream poxstrm;

	string organIds = "";

	int iRet = 0;

    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
	}
	
	try
	{		
		strSql = "SELECT distinct b.organ_id FROM main_drive_system a JOIN main_data_subscribe b ON a.systemid = b.systemid WHERE a.status = 1 AND b.status = 1 AND b.data_status = 1 AND a.syscode = '"+baseCode+"'";

		LOG_INFO("sql = [%s]", strSql.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(strSql.c_str());
		
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		int flag = 0;
		while(poxstrm.m_res->next())
		{
			stringstream ss;
			string strOrganId = "";
			
			ss<<poxstrm.m_res->getInt(1);
			ss>>strOrganId;

			if(0 == flag)
			{
				organIds = "(" + strOrganId;
			}
			else
			{
				organIds += "," + strOrganId;
			}
			flag++;
		}
		if(0 != organIds.length())
		{
			organIds += ")";
		}
		
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]", e.getErrorCode(),e.what());		
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
        LOG_ERROR("exception");		
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (organIds.length() < 1)
    {
        LOG_ERROR("not found organ");		
		return SYS_DB_QUERY_NOTFOUND;
    }
    
	iRet = getOneTopOrganId(organIds,organId);
	LOG_DEBUG("get top organ_id organId = [%d]", organId);
	
	return iRet;
}

//根据organid获取公司编码
int servicedb::getCompanyCode(int organId,string &companyCode)
{
    proxStream poxstrm;

    LOG_DEBUG("organId=[%d]", organId);

    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
	}

    if(organId <= 0)
    {
        LOG_ERROR(" parameter error");
		return SYS_ERR_PARA_INVALID;
    }

    string sOrganId = "";
    stringstream ss;
    ss<<organId;
    ss>>sOrganId;
    
    string strSql = "";

    strSql = "select company_code from tb_uhome_organ where organ_id = " + sOrganId;
	LOG_INFO("sql = [%s]", strSql.c_str());
    
	try
	{
		poxstrm.m_pstmt = m_connect->prepareStatement(strSql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		while(poxstrm.m_res->next())
		{
            companyCode = poxstrm.m_res->getString(1);
		}
	}
	
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]", e.getErrorCode(),e.what());				
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("error");		
		return SYS_DB_QUERY_UNKNOWERR;
	}	

	return SYS_ERR_SUCCESS;
}

//根据员工ID获取关联的其中一个职位名称
int servicedb::getJobNameByUserId(const long userId,const long organId,string& jobName)
{
    proxStream poxstrm;
    vector<long> jobIds;
    
    // 检查数据库连接
    if (!isValid())
    {
    	LOG_ERROR("connection is invalid.");
		return SYS_DB_DISCONNECT;
	}
	
	try
	{
        string strSql = "";
        stringstream ss;
        string sUserId = "";
        ss<<userId;
        ss>>sUserId;
        
        strSql = "select jobid from tb_uhome_user_jobtitle where user_id = " + sUserId;
        LOG_INFO("sql=[%s]", strSql.c_str());
        
		poxstrm.m_pstmt = m_connect->prepareStatement(strSql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        while (poxstrm.m_res->next())
		{
			long jobId = poxstrm.m_res->getInt(1);		
            if (jobId > 0)
            {
                jobIds.push_back(jobId);
            }
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");		
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (jobIds.empty())
    {
        LOG_ERROR("not found record");	
        return SYS_DB_QUERY_NOTFOUND;
    }

    //根据职位ID获取职位名称和组织ID，优先返回相同组织ID的职位名称
    map<long,string> organJobMap;
    int iRet = getJobOrganInfoByJobIds(jobIds,organJobMap);
    if (!organJobMap.empty())
    {
        map<long,string>::iterator it = organJobMap.find(organId);
        if (it != organJobMap.end())
        {
            jobName = it->second;
        }
        else
        {
            jobName = organJobMap.begin()->second;
        }
    }
    else
    {
        return iRet;
    }
    
    return SYS_ERR_SUCCESS;
}

//根据职位ID列表获取组织机构与职位名称关联信息
int servicedb::getJobOrganInfoByJobIds(vector<long>& jobIds,map<long,string>& organJobMap)
{
    proxStream poxstrm;
    bool bFound = false;
    
    if(NULL == m_connect)
    {
		LOG_ERROR("connect is null");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{
        string strIdList = "";
        vecIdsToQueryString(jobIds,strIdList);
        
        string strSql = "select organ_id,job_name from org_jobtitle_rel where status = 1 and id in " + strIdList;
        LOG_INFO("sql=[%s]", strSql.c_str());
        
		poxstrm.m_pstmt = m_connect->prepareStatement(strSql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        while (poxstrm.m_res->next())
		{
			long organId = poxstrm.m_res->getInt(1);	
            string name = poxstrm.m_res->getString(2);

            organJobMap[organId] = name;
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");		
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (organJobMap.empty())
    {
        LOG_ERROR("not found record");	
        return SYS_DB_QUERY_NOTFOUND; 
    }
    
    return SYS_ERR_SUCCESS;
}

int servicedb::QueryPositionInfoByCommId(const long commId, stuTbUhomeCommunityPositionTab &position)
{
    proxStream poxstrm;
    bool bFound = false;
    
    if(NULL == m_connect)
    {
		LOG_ERROR("connect is null");
        return SYS_DB_DISCONNECT;
    }
    
    ostringstream osStrCommId;
	string strCommId;
    osStrCommId << commId;
    strCommId = osStrCommId.str();
    
	try
	{        
        string strSql = "select position_id,position_type,sub_position_type,position_picture_path,description,position_name,state,create_date "
                        "from tb_uhome_community_position where sub_position_type = 3 and position_type = 1 and up_position_id = -1 and "
                        "object_id = community_id and community_id = " + strCommId ;
        
		poxstrm.m_pstmt = m_connect->prepareStatement(strSql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        while (poxstrm.m_res->next())
		{
            position.position_id           = poxstrm.m_res->getInt(1);
            position.position_type         = poxstrm.m_res->getInt(2);
            position.sub_position_type     = poxstrm.m_res->getInt(3);
            position.position_picture_path = poxstrm.m_res->getString(4);
            position.description           = poxstrm.m_res->getString(5);
            position.position_name         = poxstrm.m_res->getString(6);
            position.state                 = poxstrm.m_res->getInt(7);
            position.create_date           = poxstrm.m_res->getString(8);
            
            bFound = true;
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");		
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (!bFound)
    {
        LOG_ERROR("not found record");	
        return SYS_DB_QUERY_NOTFOUND; 
    }
    
    return SYS_ERR_SUCCESS;  
}

int servicedb::getThirdCustIdByCustId(const int& custId, string &thirdCustId)
{
    proxStream poxstrm;
    bool bFound = false;
    
    if(NULL == m_connect)
    {
		LOG_ERROR("connect is null");
        return SYS_DB_DISCONNECT;
    }
    
	try
	{        
        string sql = "select e_user_id from customer where cust_id = " + to_string(custId);
        LOG_INFO("sql = [%s]", sql.c_str());
		poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        while (poxstrm.m_res->next())
		{
            thirdCustId = poxstrm.m_res->getString(1);
            
            bFound = true;
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");		
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (!bFound)
    {
        LOG_ERROR("not found record");	
        return SYS_DB_QUERY_NOTFOUND; 
    }
    
    return SYS_ERR_SUCCESS;  
}

int servicedb::getThirdResIdByObjId(const int& objId, string &thirdResId)
{
    proxStream poxstrm;
    bool bFound = false;
    
    if(NULL == m_connect)
    {
		LOG_ERROR("connect is null");
        return SYS_DB_DISCONNECT;
    }
    
	try
	{        
        string sql = "select e_house_id from tb_uhome_house where house_id = " + to_string(objId);
        LOG_INFO("sql = [%s]", sql.c_str());
		poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        while (poxstrm.m_res->next())
		{
            thirdResId = poxstrm.m_res->getString(1);
            
            bFound = true;
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");		
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (!bFound)
    {
        LOG_ERROR("not found record");	
        return SYS_DB_QUERY_NOTFOUND; 
    }
    
    return SYS_ERR_SUCCESS;  
}

int servicedb::getBaseCodeById(const long systemId,string& baseCode,long& organId)
{
    proxStream poxstrm;
    bool bFound = false;
    
	sql::Connection *connect = multidb::MySQLDBPool::GetMySQLPool()->GetConnection(DB_NUM2);
	if(NULL == connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}
	connect->setAutoCommit(true);
    
	try
	{        
        string strSql = "select syscode,organ_id from main_drive_system where status = 1 and systemid = " + to_string(systemId);
        //LOG_INFO("sql = [%s]", strSql.c_str());
		poxstrm.m_pstmt = connect->prepareStatement(strSql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        if (poxstrm.m_res->next())
		{
            baseCode.assign(poxstrm.m_res->getString(1));
			organId = poxstrm.m_res->getInt(2);
            
            bFound = true;
		}
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");		
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (!bFound)
    {
        LOG_ERROR("not found record");	
        return SYS_DB_QUERY_NOTFOUND; 
    }
    
    return SYS_ERR_SUCCESS;
}

int servicedb::getDataAreaCodeById(const long dataAreaId,string& dataAreaCode)
{
    proxStream poxstrm;
    bool bFound = false;
    
	sql::Connection *connect = multidb::MySQLDBPool::GetMySQLPool()->GetConnection(DB_NUM2);
	if(NULL == connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}
	connect->setAutoCommit(true);
    
	try
	{        
        string strSql = "select area_code from main_data_area where status = 1 and data_area_id = " + to_string(dataAreaId);
        //LOG_INFO("sql = [%s]", strSql.c_str());
		poxstrm.m_pstmt = connect->prepareStatement(strSql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        if (poxstrm.m_res->next())
		{
            dataAreaCode.assign(poxstrm.m_res->getString(1));
            
            bFound = true;
		}
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");		
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (!bFound)
    {
        LOG_ERROR("not found record");	
        return SYS_DB_QUERY_NOTFOUND; 
    }
    
    return SYS_ERR_SUCCESS;
}


int servicedb::queryOrganIdByfeeItemTypeId(long& organId, const long& feeItemTypeId)
{
    proxStream poxstrm;
    bool bFound = false;
    
    if(NULL == m_connect)
    {
		LOG_ERROR("connect is null");
        return SYS_DB_DISCONNECT;
    }
    
	try
	{        
        string sql = "select organ_id from tb_uhome_fee_item_type where fee_item_type_id = " + to_string(feeItemTypeId);
        LOG_INFO("sql = [%s]", sql.c_str());
		poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

        while (poxstrm.m_res->next())
		{
            organId = poxstrm.m_res->getInt(1);
            
            bFound = true;
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");		
		return SYS_DB_QUERY_UNKNOWERR;
	}

    if (!bFound)
    {
        LOG_ERROR("not found record");	
        return SYS_DB_QUERY_NOTFOUND; 
    }
    
	return SYS_ERR_SUCCESS;
}

int servicedb::getEquipmentSupplierNameById(long id, string &strName)
{
	proxStream poxstrm;

	if(NULL == m_connect)
	{
		LOG_ERROR("connect is null");
		return SYS_DB_DISCONNECT;
	}
	strName.clear();

	try
	{
		string sql = "select equipment_supplier_name from tb_uhome_equipment_supplier where equipment_supplier_id = ?";
		LOG_INFO("sql = [%s], equipment_supplier_id:=%ld", sql.c_str(), id);
		poxstrm.m_pstmt = m_connect->prepareStatement(sql.c_str());
		poxstrm.m_pstmt->setInt64(1, id);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

		while (poxstrm.m_res->next())
		{
			strName = poxstrm.m_res->getString(1);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("unknown exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}

	return SYS_ERR_SUCCESS;
}

// 业务查询函数end
 

//定向推送begin

int servicedb::getOrganBatch(int db, long cursor, long max, vector<long>& idList, vecOrganList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.organ_id,a.region_code,b.organ_code,a.ismultipar,a.name,a.py_name,a.status,a.create_time,a.orgtype,a.is_head_part,a.reg_province,"
				   " a.reg_city,a.update_time,a.organ_icon,a.userdefined_name,a.organ_type,a.e_organ_id,a.e_source"
				   " FROM organ a left join organ_rel b on a.organ_id = b.organ_id"
				   " WHERE a.organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by b.organ_code asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{
            stuOrganTab data;
            
            data.organ_id = poxstrm.m_res->getInt(1);
            data.region_code.assign(poxstrm.m_res->getString(2));
            data.organ_code.assign(poxstrm.m_res->getString(3));
            data.ismultipar = poxstrm.m_res->getInt(4);
            data.name.assign(poxstrm.m_res->getString(5));
            data.py_name.assign(poxstrm.m_res->getString(6));
            data.status = poxstrm.m_res->getInt(7);
            data.create_time.assign(poxstrm.m_res->getString(8));
            data.orgtype = poxstrm.m_res->getInt(9);
            data.is_head_part = poxstrm.m_res->getInt(10);
            data.reg_province = poxstrm.m_res->getInt(11);
            data.reg_city = poxstrm.m_res->getInt(12);
            data.update_time.assign(poxstrm.m_res->getString(13));
            data.organ_icon.assign(poxstrm.m_res->getString(14));
            data.userdefined_name.assign(poxstrm.m_res->getString(15));
            data.organ_type = poxstrm.m_res->getInt(16);
            data.e_organ_id.assign(poxstrm.m_res->getString(17));
            data.e_source.assign(poxstrm.m_res->getString(18));

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}


int servicedb::getCommunityBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeCommList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.ORGAN_ID,a.custom_area_id,a.NAME,a.PY_SNAME,a.ADDRESS,a.community_type,a.STATUS,a.build_time,a.take_over_begin_time,"
				   " a.first_join_date,a.total_area,a.build_area,a.DESCRIPTION,a.charge_type,a.REGION,a.CREATE_TIME,a.UPDATE_TIME,a.e_community_id,a.province,a.city,a.street, a.code "
				   " FROM tb_uhome_community a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.COMMUNITY_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }

		while(poxstrm.m_res->next())
		{
			stuTbUhomeCommunityTab data;

			data.community_id = poxstrm.m_res->getInt(1);
			data.organ_id = poxstrm.m_res->getInt(2);
	        data.custom_area_id = poxstrm.m_res->getInt(3);
	        data.name.assign(poxstrm.m_res->getString(4));
	        data.py_sname.assign(poxstrm.m_res->getString(5));
	        data.address.assign(poxstrm.m_res->getString(6));
	        data.community_type.assign(poxstrm.m_res->getString(7));
	        data.status = poxstrm.m_res->getInt(8);
	        data.build_time.assign(poxstrm.m_res->getString(9));
	        data.take_over_begin_time.assign(poxstrm.m_res->getString(10));
	        data.first_join_date.assign(poxstrm.m_res->getString(11));
	        data.total_area.assign(poxstrm.m_res->getString(12));
	        data.build_area.assign(poxstrm.m_res->getString(13));
	        data.description.assign(poxstrm.m_res->getString(14));
	        data.charge_type = poxstrm.m_res->getInt(15);
	        data.region = poxstrm.m_res->getInt(16);
	        data.create_time.assign(poxstrm.m_res->getString(17));
	        data.update_time.assign(poxstrm.m_res->getString(18));
	        data.thirdCommunityId.assign(poxstrm.m_res->getString(19));
            data.province = poxstrm.m_res->getInt(20);
            data.city = poxstrm.m_res->getInt(21);
            data.street = poxstrm.m_res->getInt(22);
			data.code.assign(poxstrm.m_res->getString(23));

			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
	
}

int servicedb::getPositionBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeCommPosiList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.POSITION_ID,a.POSITION_TYPE,a.SUB_POSITION_TYPE,a.POSITION_PICTURE_PATH,a.DESCRIPTION,a.POSITION_NAME,a.CREATE_DATE,"
				   " a.MODIFY_DATE,a.STATE, a.OBJECT_ID, a.up_position_id"
				   " FROM tb_uhome_community_position a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.POSITION_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{
			stuTbUhomeCommunityPositionTab data;
			
			data.community_id = poxstrm.m_res->getInt(1);
			data.position_id = poxstrm.m_res->getInt(2);
			data.position_type = poxstrm.m_res->getInt(3);
			data.sub_position_type = poxstrm.m_res->getInt(4);
			data.position_picture_path.assign(poxstrm.m_res->getString(5));
			data.description.assign(poxstrm.m_res->getString(6));
			data.position_name.assign(poxstrm.m_res->getString(7));
			data.create_date.assign(poxstrm.m_res->getString(8));
			data.modify_date.assign(poxstrm.m_res->getString(9));
			data.state = poxstrm.m_res->getInt(10);
			data.objId = poxstrm.m_res->getString(11);
            data.up_position_id = poxstrm.m_res->getInt(12);
		
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getAreaBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeAreaList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.AREA_ID,a.NAME,a.STATUS,a.CREATE_TIME,a.UPDATE_TIME,a.BUTLER_NAME,a.BUTLER_TEL"
				   " FROM tb_uhome_area a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.AREA_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{
			stuTbUhomeAreaTab data;
			
			data.community_id = poxstrm.m_res->getInt(1);
			data.area_id = poxstrm.m_res->getInt(2);
			data.name.assign(poxstrm.m_res->getString(3));
			data.status = poxstrm.m_res->getInt(4);
			data.create_time.assign(poxstrm.m_res->getString(5));
			data.update_time.assign(poxstrm.m_res->getString(6));
			data.butler_name.assign(poxstrm.m_res->getString(7));
			data.butler_tel.assign(poxstrm.m_res->getString(8));
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getBuildBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeBuildList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.BUILD_ID,a.AREA_ID,a.STATUS,a.NAME,a.BUILD_FLOOR,a.CREATE_TIME,a.UPDATE_TIME,a.CODE,a.e_build_id, a.build_house_type"
				   " FROM tb_uhome_build a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.BUILD_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeBuildTab data;
			
			data.community_id = poxstrm.m_res->getInt(1);			
			data.build_id = poxstrm.m_res->getInt(2);
			data.area_id = poxstrm.m_res->getInt(3);
			data.status = poxstrm.m_res->getInt(4);
			data.name.assign(poxstrm.m_res->getString(5));
			data.build_floor = poxstrm.m_res->getInt(6);
			data.create_time.assign(poxstrm.m_res->getString(7));
			data.update_time.assign(poxstrm.m_res->getString(8));
			data.code.assign(poxstrm.m_res->getString(9));
			data.thirdBuildId.assign(poxstrm.m_res->getString(10));
			data.build_house_type.assign(poxstrm.m_res->getString(11));
	
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getUnitBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeBuildUnitList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.build_sid,a.SID,a.unit_name,a.STATUS,a.syn_time,a.CODE,a.e_unit_id"
				   " FROM tb_uhome_build_unit a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.SID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeBuildUnitTab data;
							
			data.build_sid = poxstrm.m_res->getInt(1);
			data.sid = poxstrm.m_res->getInt(2);
			data.unit_name.assign(poxstrm.m_res->getString(3));
			data.status = poxstrm.m_res->getInt(4);
			data.syn_time.assign(poxstrm.m_res->getString(5));
			data.code.assign(poxstrm.m_res->getString(6));
			data.thirdUnitId.assign(poxstrm.m_res->getString(7));

			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getHouseBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeHouseList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.HOUSE_ID,a.BUILD_ID,a.unit_id,a.ROOM_NO,a.FLOOR,a.BILL_AREA,a.AREA,a.HOUSE_TYPE,a.house_category,a.main_house_id,"
				   " a.sub_house_id,a.HOUSE_STATUS,a.status_type,a.CREATE_TIME,a.UPDATE_TIME,a.STATUS,a.CODE,a.USE_AREA,a.HOUSE_NAME,a.E_HOUSE_ID,a.resources_type,"
				   " a.inner_area,a.SHARE_AREA,a.basement,a.sales_area,a.GARDEN,a.floor_id, a.virtual_flag, a.res_type"
				   " FROM tb_uhome_house a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.HOUSE_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeHouseTab data;
											
			data.community_id = poxstrm.m_res->getInt(1);			
			data.house_id = poxstrm.m_res->getInt(2);
			data.build_id = poxstrm.m_res->getInt(3);
			data.unit_id = poxstrm.m_res->getInt(4);
			data.room_no.assign(poxstrm.m_res->getString(5));
			data.floor = poxstrm.m_res->getInt(6);
			data.bill_area = poxstrm.m_res->getDouble(7);
			data.area = poxstrm.m_res->getDouble(8);
			data.house_type = poxstrm.m_res->getInt(9);
			data.house_category.assign(poxstrm.m_res->getString(10));
			data.main_house_id = poxstrm.m_res->getInt(11);
			data.sub_house_id = poxstrm.m_res->getInt(12);
			data.house_status = poxstrm.m_res->getInt(13);
			data.status_type.assign(poxstrm.m_res->getString(14));
			data.create_time.assign(poxstrm.m_res->getString(15));
			data.update_time.assign(poxstrm.m_res->getString(16));
			data.status = poxstrm.m_res->getInt(17);
			data.code.assign(poxstrm.m_res->getString(18));
			data.use_area = poxstrm.m_res->getDouble(19);
			data.house_name.assign(poxstrm.m_res->getString(20));
			data.thirdHouseId.assign(poxstrm.m_res->getString(21));
			data.resType = poxstrm.m_res->getInt(22);
			data.innerArea = poxstrm.m_res->getDouble(23);
			data.shareArea = poxstrm.m_res->getDouble(24);
			data.basementArea = poxstrm.m_res->getDouble(25);
			data.salesArea = poxstrm.m_res->getDouble(26);
			data.gardenArea = poxstrm.m_res->getDouble(27);
			data.floor_id = poxstrm.m_res->getInt(28);
			data.virtual_flag = poxstrm.m_res->getInt(29);
			data.purposeType = poxstrm.m_res->getInt(30);
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
	
}

int servicedb::getUserBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeAdminUserList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.ORGAN_ID,a.USER_ID,a.NAME,a.ICO,a.TEL,a.jobid,a.JOB_NUMBER,a.EMAIL,a.SEX,a.STATUS,a.address,a.IDENTITY,a.CREATE_TIME,"
				   " a.UPDATE_TIME,a.is_butler,a.staff_type,a.curr_address_code,a.curr_address,a.e_user_id,a.user_level,a.position_type,a.persg,a.user_face,"
				   " a.user_title,a.key_position,a.edu_id, a.acct_code, a.acct_belong "
				   " FROM tb_uhome_admin_user a"
				   " WHERE a.ORGAN_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.USER_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stTbUhomeAdminUserTab data;
															
			data.organ_id = poxstrm.m_res->getInt(1);
			data.user_id = poxstrm.m_res->getInt(2);
			data.name.assign(poxstrm.m_res->getString(3));
			data.ico.assign(poxstrm.m_res->getString(4));
			data.tel.assign(poxstrm.m_res->getString(5));
			data.jobid = poxstrm.m_res->getInt(6);
			data.job_number.assign(poxstrm.m_res->getString(7));
			data.email.assign(poxstrm.m_res->getString(8));
			data.sex = poxstrm.m_res->getInt(9);
			data.status = poxstrm.m_res->getInt(10);
			data.address.assign(poxstrm.m_res->getString(11));
			data.identity.assign(poxstrm.m_res->getString(12));
			data.create_time.assign(poxstrm.m_res->getString(13));
			data.update_time.assign(poxstrm.m_res->getString(14));
			data.is_butler = poxstrm.m_res->getInt(15);
			data.staff_type = poxstrm.m_res->getInt(16);
			data.locationCode.assign(poxstrm.m_res->getString(17)); 	   
			data.locationAddr.assign(poxstrm.m_res->getString(18));
			data.e_user_id.assign(poxstrm.m_res->getString(19));
			data.user_level.assign(poxstrm.m_res->getString(20));
			data.position_type.assign(poxstrm.m_res->getString(21));
			data.persg.assign(poxstrm.m_res->getString(22));
			data.userFace.assign(poxstrm.m_res->getString(23));
			data.user_title.assign(poxstrm.m_res->getString(24));
			data.key_position.assign(poxstrm.m_res->getString(25));
			data.edu_id = poxstrm.m_res->getInt(26);
			data.acct_code.assign(poxstrm.m_res->getString(27));
			data.acct_belong.assign(poxstrm.m_res->getString(28));
			
			publicFuc::Trim(data.ico);
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getCustBatch(int db, long cursor, long max, vector<long>& idList, vecCustomerList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT"
				   " a.COMMUNITY_ID, a.CUST_ID, a.organ_id, a.PERSON_ID, a.USER_ID,"
				   " a.CUST_NAME, a.CUST_PHONE, a.CONTACT_PHONE, a.CUST_LEVEL, a.ADDRESS,"
				   " a.EMAIL, a.CUST_DESC, a.CRT_TIME, a.mod_time, a.CUST_CODE,"
				   " a.CUST_SOURCE, a.CUST_STATE, a.e_user_id, a.face_path, a.photo_path,"
				   " a.c_id, a.sex, a.certi_nbr, a.cust_pub_type, a.birthday,"
				   " a.cust_work_phone, a.certi_type, a.qualification, a.job, a.strategy_type,"
				   " a.ecology_type, a.province, a.city, a.region, a.business_state,"
				   " a.company_type, a.taxpayer_id "
				   " FROM customer a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.CUST_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuCustomerTab data;
				
			data.community_id = poxstrm.m_res->getInt(1);
			data.cust_id = poxstrm.m_res->getInt(2);			
			data.organ_id = poxstrm.m_res->getInt(3);
			data.person_id = poxstrm.m_res->getInt(4);
			data.user_id = poxstrm.m_res->getInt(5);
			data.cust_name.assign(poxstrm.m_res->getString(6));
			data.cust_phone.assign(poxstrm.m_res->getString(7));
			data.contact_phone.assign(poxstrm.m_res->getString(8));
			data.cust_level = poxstrm.m_res->getInt(9);
			data.address.assign(poxstrm.m_res->getString(10));
			data.email.assign(poxstrm.m_res->getString(11));
			data.cust_desc.assign(poxstrm.m_res->getString(12));
			data.crt_time.assign(poxstrm.m_res->getString(13));
			data.mod_time.assign(poxstrm.m_res->getString(14));
			data.cust_code.assign(poxstrm.m_res->getString(15));
			data.cust_source.assign(poxstrm.m_res->getString(16));
			data.cust_state = poxstrm.m_res->getInt(17);
			data.thirdCustId.assign(poxstrm.m_res->getString(18));
			data.face_path.assign(poxstrm.m_res->getString(19));
			data.photo_path.assign(poxstrm.m_res->getString(20));
			data.c_id = poxstrm.m_res->getInt(21);
			data.sex = poxstrm.m_res->getInt(22);
			data.certi_nbr.assign(poxstrm.m_res->getString(23));
			data.cust_pub_type.assign(poxstrm.m_res->getString(24));
			data.birthday.assign(poxstrm.m_res->getString(25));
			data.cust_work_phone.assign(poxstrm.m_res->getString(26));
			data.certi_type = poxstrm.m_res->getInt(27);
			data.qualification = poxstrm.m_res->getInt(28);
			data.job = poxstrm.m_res->getString(29);
			data.strategy_type = poxstrm.m_res->getInt(30);
			data.ecology_type = poxstrm.m_res->getInt(31);
			data.province = poxstrm.m_res->getInt(32);
			data.city = poxstrm.m_res->getInt(33);
			data.region = poxstrm.m_res->getInt(34);
			data.business_state = poxstrm.m_res->getInt(35);
			data.company_type = poxstrm.m_res->getString(36);
			data.taxpayer_id = poxstrm.m_res->getString(37);
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getRelBatch(int db, long cursor, long max, vector<long>& idList, vecCustHouseList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.CUST_HOUSE_REL_ID,a.OBJ_ID,a.CUST_ID,a.MAIN_FLAG,a.UP_CUST_ID,a.CUST_TYPE,a.JOIN_TIME,a.IN_TIME,a.OUT_TIME,"
				   " a.CUST_STATUS,a.CRT_TIME,a.mod_time,a.organ_id,a.CUST_REL_TYPE,a.REL_TYPE,a.RESOURCE_NAME, a.build_id, a.unit_id, a.eff_time, a.exp_time"
				   " FROM cust_house_rel a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.CUST_HOUSE_REL_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuCustHouseRelTab data;
		
			data.community_id = poxstrm.m_res->getInt(1);
			data.cust_house_rel_id = poxstrm.m_res->getInt(2);		
			data.obj_id = poxstrm.m_res->getInt(3);
			data.cust_id = poxstrm.m_res->getInt(4);
			data.main_flag.assign(poxstrm.m_res->getString(5));
			data.up_cust_id = poxstrm.m_res->getInt(6);
			data.cust_type = poxstrm.m_res->getInt(7);
			data.join_time.assign(poxstrm.m_res->getString(8));
			data.in_time.assign(poxstrm.m_res->getString(9));
			data.out_time.assign(poxstrm.m_res->getString(10));
			data.cust_status = poxstrm.m_res->getInt(11);
			data.crt_time.assign(poxstrm.m_res->getString(12));
			data.mod_time.assign(poxstrm.m_res->getString(13));
			data.organ_id = poxstrm.m_res->getInt(14);
			data.cust_rel_type = poxstrm.m_res->getInt(15);
			data.rel_type = poxstrm.m_res->getInt(16);
			data.resource_name.assign(poxstrm.m_res->getString(17));
			data.build_id = poxstrm.m_res->getInt(18);
			data.unit_id = poxstrm.m_res->getInt(19);
			data.eff_time.assign(poxstrm.m_res->getString(20));
			data.exp_time.assign(poxstrm.m_res->getString(21));
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getCarBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeCarInfoList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.community_id,a.car_id,a.house_id,a.user_name,a.room_no,a.car_select_flag,a.car_no,a.car_colour,a.car_brand,a.tel_no,a.eff_date,"
				   " a.exp_date,a.create_date,a.operator_id,a.status,a.car_user_id,a.is_owner,a.build_id,a.unit_id,a.lock_status,a.black_flag,"
				   " a.black_reason,a.black_start_time,a.black_end_time,a.car_type,a.car_no_colour,a.identity_card_upside,a.identity_card_backside,"
				   " a.driving_license_upside,a.driving_license_backside"
				   " FROM tb_uhome_car_info a"
				   " WHERE a.community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.car_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeCarInfoTab data;
			
			data.community_id = poxstrm.m_res->getInt(1);
			data.car_id = poxstrm.m_res->getInt(2);
			data.house_id = poxstrm.m_res->getInt(3);
			data.user_name.assign(poxstrm.m_res->getString(4));
			data.room_no.assign(poxstrm.m_res->getString(5));
			data.car_select_flag = poxstrm.m_res->getInt(6);
			data.car_no.assign(poxstrm.m_res->getString(7));
			data.car_colour.assign(poxstrm.m_res->getString(8));
			data.car_brand.assign(poxstrm.m_res->getString(9));
			data.tel_no.assign(poxstrm.m_res->getString(10));
			data.eff_date.assign(poxstrm.m_res->getString(11));
			data.exp_date.assign(poxstrm.m_res->getString(12));
			data.create_date.assign(poxstrm.m_res->getString(13));
			data.operator_id = poxstrm.m_res->getInt(14);
			data.status = poxstrm.m_res->getInt(15);
			data.car_user_id = poxstrm.m_res->getInt(16);
			data.is_owner = poxstrm.m_res->getInt(17);
			data.build_id = poxstrm.m_res->getInt(18);
			data.unit_id = poxstrm.m_res->getInt(19);
			data.lock_status = poxstrm.m_res->getInt(20);
			data.black_flag = poxstrm.m_res->getInt(21);
			data.black_reason.assign(poxstrm.m_res->getString(22));
			data.black_start_time.assign(poxstrm.m_res->getString(23));
			data.black_end_time.assign(poxstrm.m_res->getString(24));
			data.car_type = poxstrm.m_res->getInt(25);
			data.car_no_colour.assign(poxstrm.m_res->getString(26));
			data.identity_card_upside.assign(poxstrm.m_res->getString(27));
			data.identity_card_backside.assign(poxstrm.m_res->getString(28));
			data.driving_license_upside.assign(poxstrm.m_res->getString(29));
			data.driving_license_baclkside.assign(poxstrm.m_res->getString(30));
		
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getParkingPlaceBatch(int db, long cursor, long max, vector<long> &idList, vecParkingPlaceInfList &dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};

	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	try
	{
		sql_name = "select"
				   " community_id, place_id, place_code, type_id, description,"
				   " place_name, place_nums, place_area, place_addr, place_longitude,"
				   " place_latitude, permit_cards, acct_item_type_id, fee_item_type_id, expire_gate_value,"
				   " remind_user_id1, remind_user_id2, channel, parking_private_key, is_entity_card,"
				   " thread_car_parking_id, STATUS, parking_system_id, parking_flag, out_parking_flag,"
				   " community_parking_seq, charge_method, qr_code_status, sticks_user_list, on_line_status,"
				   " one_key_lock_status, charging_standard, manager_id, manager_name, manager_tel,"
				   " create_time, update_time"
				   " from tb_uhome_parking_place"
				   " where community_id in";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}

		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by place_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}

		LOG_INFO("sql_name=[%s] ",sql_name.c_str());

		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}

		while(poxstrm.m_res->next())
		{
			stuParkingPlaceInfoTab data;

			data.community_id = poxstrm.m_res->getInt(1);
			data.place_id = poxstrm.m_res->getInt(2);
			data.place_code = poxstrm.m_res->getString(3);
			data.type_id = poxstrm.m_res->getInt(4);
			data.description = poxstrm.m_res->getString(5);
			data.place_name = poxstrm.m_res->getString(6);
			data.place_nums = poxstrm.m_res->getInt(7);
			data.place_area = poxstrm.m_res->getDouble(8);
			data.place_addr = poxstrm.m_res->getString(9);
			data.place_longitude = poxstrm.m_res->getDouble(10);
			data.place_latitude = poxstrm.m_res->getDouble(11);
			data.permit_cards = poxstrm.m_res->getInt(12);
			data.acct_item_type_id = poxstrm.m_res->getInt(13);
			data.fee_item_type_id = poxstrm.m_res->getInt(14);
			data.expire_gate_value = poxstrm.m_res->getInt(15);
			data.remind_user_id1 = poxstrm.m_res->getInt(16);
			data.remind_user_id2 = poxstrm.m_res->getInt(17);
			data.channel = poxstrm.m_res->getInt(18);
			data.parking_private_key = poxstrm.m_res->getString(19);
			data.is_entity_card = poxstrm.m_res->getInt(20);
			data.thread_car_parking_id = poxstrm.m_res->getString(21);
			data.status = poxstrm.m_res->getInt(22);
			data.parking_system_id = poxstrm.m_res->getInt(23);
			data.parking_flag = poxstrm.m_res->getInt(24);
			data.out_parking_flag = poxstrm.m_res->getInt(25);
			data.community_parking_seq = poxstrm.m_res->getInt(26);
			data.charge_method = poxstrm.m_res->getInt(27);
			data.qr_code_status = poxstrm.m_res->getInt(28);
			data.sticks_user_list = poxstrm.m_res->getString(29);
			data.on_line_status = poxstrm.m_res->getInt(30);
			data.one_key_lock_status = poxstrm.m_res->getInt(31);
			data.charging_standard = poxstrm.m_res->getString(32);
			data.manager_id = poxstrm.m_res->getInt(33);
			data.manager_name = poxstrm.m_res->getString(34);
			data.manager_tel = poxstrm.m_res->getString(35);
			data.create_time = poxstrm.m_res->getString(36);
			data.update_time = poxstrm.m_res->getString(37);

			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}

	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getEquipBatch(int db, long cursor, long max, vector<long>& idList, vecEquipMentInfoList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.community_id,a.equipment_id,a.equipment_code,a.equipment_name,a.equipment_type_id,a.equipment_type_desc,a.equipment_brand,"
				   " a.equipment_model,a.equipment_posttion,a.importance,a.product_date,a.status,a.use_date,a.use_fulLife,a.supplier,a.serial_number,"
				   " a.warranty_period,a.equi_status"
				   " FROM tb_uhome_equipment_info a"
				   " WHERE a.community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.equipment_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuEquipMentInfoTab data;
			
			data.community_id = poxstrm.m_res->getInt(1);
			data.equipment_id = poxstrm.m_res->getInt(2);
			data.equipment_code.assign(poxstrm.m_res->getString(3));
			data.equipment_name.assign(poxstrm.m_res->getString(4));
			data.equipment_type_id.assign(poxstrm.m_res->getString(5));
			data.equipment_type_desc.assign(poxstrm.m_res->getString(6));
			data.equipment_brand.assign(poxstrm.m_res->getString(7));
			data.equipment_model.assign(poxstrm.m_res->getString(8));
			data.equipment_posttion.assign(poxstrm.m_res->getString(9));
			data.importance = poxstrm.m_res->getInt(10);
			data.product_date.assign(poxstrm.m_res->getString(11));
			data.status = poxstrm.m_res->getInt(12);
			data.use_date.assign(poxstrm.m_res->getString(13));
			data.use_fulLife = poxstrm.m_res->getInt(14);
			data.supplier.assign(poxstrm.m_res->getString(15));
			data.serial_number.assign(poxstrm.m_res->getString(16));
			data.warranty_period.assign(poxstrm.m_res->getString(17));
			data.equi_status = poxstrm.m_res->getInt(18);

			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getCustAreaBatch(int db, long cursor, long max, vector<long>& idList, vecOrganAreaRelList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.organ_id,a.custom_area_id,a.name,a.status"
				   " FROM organ_area_rel a"
				   " WHERE a.organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.custom_area_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuOrganAreaRelTab data;
							
			data.organ_id = poxstrm.m_res->getInt(1);
			data.custom_area_id = poxstrm.m_res->getInt(2);
			data.name.assign(poxstrm.m_res->getString(3));
			data.status = poxstrm.m_res->getInt(4);

			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
	
}

int servicedb::getCarPlaceBatch(int db, long cursor, long max, vector<long>& idList, vecParkingTabList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.PARKING_ID,a.parking_area_id,a.PLACE_ID,a.NAME,a.CODE,a.CREATE_TIME,a.eff_date,a.exp_date,a.OBJ_TYPE,"
				   " a.OBJ_STATUS,a.UPDATE_TIME,a.STATUS,a.DESCRIPTION,a.PARKING_TYPE,a.USE_AREA,a.SHARE_AREA,a.PROPERTY_AREA,a.THREAD_PARKING_Id"
				   " FROM tb_uhome_parking a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.PARKING_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuParkingTab data;
			
			data.community_id = poxstrm.m_res->getInt(1);
			data.parking_id = poxstrm.m_res->getInt(2);
			data.parking_area_id = poxstrm.m_res->getInt(3);
			data.place_id = poxstrm.m_res->getInt(4);
			data.name.assign(poxstrm.m_res->getString(5));
			data.code.assign(poxstrm.m_res->getString(6));
			data.create_time.assign(poxstrm.m_res->getString(7));
			data.eff_date.assign(poxstrm.m_res->getString(8));
			data.exp_date.assign(poxstrm.m_res->getString(9));
			data.obj_type = poxstrm.m_res->getInt(10);
			data.obj_status = poxstrm.m_res->getInt(11);
			data.update_time.assign(poxstrm.m_res->getString(12));
			data.status = poxstrm.m_res->getInt(13);
			data.description.assign(poxstrm.m_res->getString(14));
			data.parking_type = poxstrm.m_res->getInt(15);
			data.use_area  = poxstrm.m_res->getDouble(16);
			data.share_area = poxstrm.m_res->getDouble(17);
			data.property_area = poxstrm.m_res->getDouble(18);
			data.thread_parking_id.assign(poxstrm.m_res->getString(19));
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
	
}

int servicedb::getCustCarRelBatch(int db, long cursor, long max, vector<long>& idList, vecCustCarRelList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.CUST_HOUSE_PARKING_REL_ID,a.CUST_HOUSE_REL_ID,a.PARKING_ID,a.EFF_DATE,a.EXP_DATE,a.USER_ID,a.STATUS"
				   " FROM cust_house_parking_rel a"
				   " WHERE a.CUST_HOUSE_REL_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.CUST_HOUSE_PARKING_REL_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuCustHouseParkRelTab data;
			
			data.cust_house_parking_rel_id = poxstrm.m_res->getInt(1);
			data.cust_house_rel_id = poxstrm.m_res->getInt(2);
			data.parking_id = poxstrm.m_res->getInt(3);
			data.eff_date.assign(poxstrm.m_res->getString(4));
			data.exp_date.assign(poxstrm.m_res->getString(5));
			data.user_id = poxstrm.m_res->getInt(6);
			data.status.assign(poxstrm.m_res->getString(7));
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getJobTitleBatch(int db, long cursor, long max, vector<long>& idList, vecJobTitleList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.ORGAN_Id,a.jobid,a.jobname,a.jobcode,a.status"
				   " FROM jobtitle a"
				   " WHERE a.ORGAN_Id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.jobid asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuJobTitleTab data;
				
			data.organ_id = poxstrm.m_res->getInt(1);
			data.jobid = poxstrm.m_res->getInt(2);
			data.jobname.assign(poxstrm.m_res->getString(3));
			data.jobcode.assign(poxstrm.m_res->getString(4));
			data.status = poxstrm.m_res->getInt(5);
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

//????
//int servicedb::getAppUserBatch(int db, long cursor, long max, vector<long>& idList, xxx& dataList)
//{
//	return SYS_ERR_SUCCESS;
//}

int servicedb::getParkingEquipBatch(int db, long cursor, long max, vector<long>& idList, vecParkingEquipmentList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.PARKING_EQUIP_ID,a.PLACE_ID,a.PARKING_AREA_ID,a.DOOR_ID,a.LANE_ID,a.EQUIPMENT_NO,a.EQUIPMENT_NAME,"
				   " a.EQUIPMENT_TYPE,a.EQUIPMENT_TYPE_NAME,a.EQUIPMENT_MODEL,a.MANUFACTURER,a.EQUIPMENT_STATUS,a.THIRD_PARKING_EQUIP_ID,a.operator_id,"
				   " a.CHANNEL,a.STATUS,a.DESCRIPTION,a.CREATE_TIME,a.CREATE_USER,a.UPDATE_TIME,a.UPDATE_USER"
				   " FROM parking_equipment a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.jobid asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuParkingEquipmentTab data;
			
			data.community_id = poxstrm.m_res->getInt(1);
			data.parking_equip_id = poxstrm.m_res->getInt(2);
			data.place_id = poxstrm.m_res->getInt(3);
			data.parking_area_id = poxstrm.m_res->getInt(4);
			data.door_id = poxstrm.m_res->getInt(5);
			data.lane_id = poxstrm.m_res->getInt(6);
			data.equipment_no.assign(poxstrm.m_res->getString(7));
			data.equipment_name.assign(poxstrm.m_res->getString(8));
			data.equipment_type.assign(poxstrm.m_res->getString(9));
			data.equipment_type_name.assign(poxstrm.m_res->getString(10));
			data.equipment_model.assign(poxstrm.m_res->getString(11));
			data.manufacturer.assign(poxstrm.m_res->getString(12));
			data.equipment_status.assign(poxstrm.m_res->getString(13));
			data.third_parking_equip_id.assign(poxstrm.m_res->getString(14));
			data.operator_id = poxstrm.m_res->getInt(15);
			data.channel = poxstrm.m_res->getInt(16);
			data.status = poxstrm.m_res->getInt(17);
			data.description.assign(poxstrm.m_res->getString(18));
			data.create_time.assign(poxstrm.m_res->getString(19));
			data.create_user = poxstrm.m_res->getInt(20);
			data.update_time.assign(poxstrm.m_res->getString(21));
			data.update_user = poxstrm.m_res->getInt(22);
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getParkingEquipAuthBatch(int db, long cursor, long max, vector<long>& idList, vecParkingEquipAuthList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.COMMUNITY_ID,a.equip_auth_id,a.LANE_ID,a.rel_id,a.operator_id,a.eff_date,a.exp_date,a.STATUS,a.CREATE_TIME,a.UPDATE_TIME"
				   " FROM parking_equip_auth a"
				   " WHERE a.COMMUNITY_ID in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.equip_auth_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuParkingEquipAuthTab data;
			
			data.community_id = poxstrm.m_res->getInt(1);
			data.equip_auth_id = poxstrm.m_res->getInt(2);
			data.lane_id = poxstrm.m_res->getInt(3);
			data.rel_id = poxstrm.m_res->getInt(4);
			data.operator_id = poxstrm.m_res->getInt(5);
			data.eff_date.assign(poxstrm.m_res->getString(6));
			data.exp_date.assign(poxstrm.m_res->getString(7));
			data.status = poxstrm.m_res->getInt(8);
			data.create_time.assign(poxstrm.m_res->getString(9));
			data.update_time.assign(poxstrm.m_res->getString(10));
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getParkingCardRelBatch(int db, long cursor, long max, vector<long>& idList, vecBillOwnerParkingCardRelList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.rel_id,a.card_id,a.PLACE_ID,a.parking_area_id,a.car_id,a.create_date,a.status,a.update_date,a.community_id"
				   " FROM bill_owner_parking_card_rel a"
				   " WHERE a.community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.rel_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuBillOwnerParkingCardRelTab data;
						
			data.rel_id = poxstrm.m_res->getInt(1);
			data.card_id = poxstrm.m_res->getInt(2);
			data.place_id = poxstrm.m_res->getInt(3);
			data.parking_area_id = poxstrm.m_res->getInt(4);
			data.car_id = poxstrm.m_res->getInt(5);
			data.create_date.assign(poxstrm.m_res->getString(6));
			data.status = poxstrm.m_res->getInt(7);
			data.update_date.assign(poxstrm.m_res->getString(8));
			data.community_id = poxstrm.m_res->getInt(9);
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getParkingCardDefBatch(int db, long cursor, long max, vector<long>& idList, vecBillParkingCardDefList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.community_id,a.card_type_id,a.organ_id,a.card_name,a.card_effictive_type,a.cycle,a.create_time,a.card_type_code,"
				   " a.unit_name,a.charge_status,a.costing,a.status,a.eff_date,a.exp_date,a.parking_type,a.place_id"
				   " FROM bill_parking_card_def a"
				   " WHERE a.community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.card_type_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuBillParkingCardDefTab data;
									
			data.community_id = poxstrm.m_res->getInt(1);
			data.card_type_id = poxstrm.m_res->getInt(2);
			data.organ_id = poxstrm.m_res->getInt(3);
			data.card_name.assign(poxstrm.m_res->getString(4));
			data.card_effictive_type = poxstrm.m_res->getInt(5);
			data.cycle = poxstrm.m_res->getInt(6);
			data.create_time.assign(poxstrm.m_res->getString(7));
			data.card_type_code.assign(poxstrm.m_res->getString(8));
			data.unit_name.assign(poxstrm.m_res->getString(9));
			data.charge_status = poxstrm.m_res->getInt(10);
			data.costing.assign(poxstrm.m_res->getString(11));
			data.status = poxstrm.m_res->getInt(12);
			data.eff_date.assign(poxstrm.m_res->getString(13));
			data.exp_date.assign(poxstrm.m_res->getString(14));
			data.parking_type = poxstrm.m_res->getInt(15);
			data.place_id = poxstrm.m_res->getInt(16);
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getEquipTypeBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.equipment_id,a.equipment_name,a.equipment_type,a.equipment_code,a.organ_id,a.up_equipment_id"
				   " FROM tb_uhome_equipment a"
				   " WHERE a.organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.equipment_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeEquipmentTab data;
			
			data.equipment_id = poxstrm.m_res->getInt(1);
			data.equipment_name.assign(poxstrm.m_res->getString(2));
			data.equipment_type.assign(poxstrm.m_res->getString(3));
			data.equipment_code.assign(poxstrm.m_res->getString(4));
			data.organ_id = poxstrm.m_res->getInt(5);
			data.up_equipment_id = poxstrm.m_res->getInt(6);
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
	
}

int servicedb::getEquipAttrBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentAttrList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.equipment_attr_id,a.equipment_attr_name,a.equipment_attr_type,a.equipment_attr_code,a.equipment_attr_src_type,a.organ_id"
				   " FROM tb_uhome_equipment_attr a"
				   " WHERE a.organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.equipment_attr_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeEquipmentAttrTab data;
			
			data.equipment_attr_id = poxstrm.m_res->getInt(1);
			data.equipment_attr_name.assign(poxstrm.m_res->getString(2));
			data.equipment_attr_type = poxstrm.m_res->getInt(3);
			data.equipment_attr_code.assign(poxstrm.m_res->getString(4));
			data.equipment_attr_src_type = poxstrm.m_res->getInt(5);
			data.organ_id = poxstrm.m_res->getInt(6);
	
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

//tb_uhome_equipment_attr_val ????
int servicedb::getEquipAttrValBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentAttrValList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.equipment_attr_val_id,a.equipment_attr_value,a.equipment_attr_val_code"
				   " FROM tb_uhome_equipment_attr_val a";
				   
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.equipment_attr_val_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeEquipmentAttrValTab data;
						
			data.equipment_attr_val_id = poxstrm.m_res->getInt(1);
			data.equipment_attr_value.assign(poxstrm.m_res->getString(2));
			data.equipment_attr_val_code.assign(poxstrm.m_res->getString(3));
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getEquipInstBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentInstList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.organ_id,a.equipment_inst_id,a.equipment_id,a.equipment_inst_type,a.equipment_inst_code,a.equipment_inst_name,"
				   " a.equipment_inst_brand,a.equipment_inst_size_l,a.equipment_inst_size_w,a.equipment_inst_size_h,a.equipment_inst_model,"
				   " a.equipment_inst_desc,a.equipment_inst_status,a.up_equipment_inst_id,a.equipment_inst_price,a.equipment_count,a.house_id,"
				   " a.position,a.img_path,a.check_type,a.exp_date,a.max_val,a.operat_user_id,a.manage_user_id,a.community_id,"
				   " a.equipment_supplier_id, a.equipment_supplier_con, a.equipment_supplier_phone, a.factory_date, a.equipment_area_id,"
				   " a.device_id, a.vendor, a.operat_user_name, a.manage_user_name, a.install_date,"
				   " a.equipment_area_name "
				   " FROM tb_uhome_equipment_inst a"
				   " WHERE a.organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.equipment_inst_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeEquipmentInstTab data;
			
			data.organ_id = poxstrm.m_res->getInt(1);
			data.equipment_inst_id = poxstrm.m_res->getInt(2);
			data.equipment_id = poxstrm.m_res->getInt(3);
			data.equipment_inst_type.assign(poxstrm.m_res->getString(4));
			data.equipment_inst_code.assign(poxstrm.m_res->getString(5));
			data.equipment_inst_name.assign(poxstrm.m_res->getString(6));
			data.equipment_inst_brand.assign(poxstrm.m_res->getString(7));
			data.equipment_inst_size_l.assign(poxstrm.m_res->getString(8));
			data.equipment_inst_size_w.assign(poxstrm.m_res->getString(9));
			data.equipment_inst_size_h.assign(poxstrm.m_res->getString(10));
			data.equipment_inst_model.assign(poxstrm.m_res->getString(11));
			data.equipment_inst_desc.assign(poxstrm.m_res->getString(12));
			data.equipment_inst_status = poxstrm.m_res->getInt(13);
			data.up_equipment_inst_id  = poxstrm.m_res->getInt(14);
			data.equipment_inst_price.assign(poxstrm.m_res->getString(15));
			data.equipment_count = poxstrm.m_res->getInt(16);
			data.house_id = poxstrm.m_res->getInt(17);
			data.position.assign(poxstrm.m_res->getString(18));
			data.img_path.assign(poxstrm.m_res->getString(19));
			data.check_type.assign(poxstrm.m_res->getString(20));
			data.exp_date.assign(poxstrm.m_res->getString(21));
			data.max_val.assign(poxstrm.m_res->getString(22));
			data.operat_user_id = poxstrm.m_res->getInt(23);
			data.manage_user_id = poxstrm.m_res->getInt(24);
			data.community_id = poxstrm.m_res->getInt(25);

			data.equipment_supplier_id = poxstrm.m_res->getString(26);		// 供应商id
			data.equipment_supplier_con = poxstrm.m_res->getString(27);		// 供应商联系人
			data.equipment_supplier_phone = poxstrm.m_res->getString(28);		// 供应商电话
			data.factory_date = poxstrm.m_res->getString(29);		// 出厂日期
			data.equipment_area_id = poxstrm.m_res->getString(30);		// 设备区域id
			data.device_id = poxstrm.m_res->getString(31);		// 外部设备ID
			data.vendor = poxstrm.m_res->getString(32);		// 设备采集供应商
			data.operat_user_name = poxstrm.m_res->getString(33);		// 设备负责人名称
			data.manage_user_name = poxstrm.m_res->getString(34);		// 设备管理人名称
			data.install_date = poxstrm.m_res->getString(35);		// 安装日期
			data.equipment_area_name = poxstrm.m_res->getString(36);		// 设备区域名称
			
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getEquipInstAttrBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeEquipmentInstAttrList& dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.organ_id,a.equipment_inst_attr_id,a.equipment_inst_id,a.equipment_attr_id,a.equipment_attr_value,a.community_id"
				   " FROM tb_uhome_equipment_inst_attr a"
				   " WHERE a.organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.equipment_inst_attr_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeEquipmentInstAttrTab data;
						
			data.organ_id = poxstrm.m_res->getInt(1);
			data.equipment_inst_attr_id = poxstrm.m_res->getInt(2);
			data.equipment_inst_id = poxstrm.m_res->getInt(3);
			data.equipment_attr_id = poxstrm.m_res->getInt(4);
			data.equipment_attr_value.assign(poxstrm.m_res->getString(5));
			data.community_id = poxstrm.m_res->getInt(6);
	
			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getEquipmentInstRelBatch(int db, long cursor, long max, vector<long>& idList, vecEquipmentInstRelList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.organ_id,a.equipment_inst_rel_id,a.equipment_inst_a_id,a.equipment_inst_z_id,a.rel_type,a.status,a.mod_time,a.crt_time,a.community_id"
				   " FROM equipment_inst_rel a"
				   " WHERE a.organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.equipment_inst_rel_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuEquipmentInstRelTab data;
						
            data.organ_id              = poxstrm.m_res->getInt(1);
	        data.equipment_inst_rel_id = poxstrm.m_res->getInt(2);
            data.equipment_inst_a_id   = poxstrm.m_res->getInt(3);
            data.equipment_inst_z_id   = poxstrm.m_res->getInt(4);
            data.rel_type              = poxstrm.m_res->getInt(5);
            data.status                = poxstrm.m_res->getString(6);
            data.mod_time              = poxstrm.m_res->getString(7);
            data.crt_time              = poxstrm.m_res->getString(8);
            data.community_id          = poxstrm.m_res->getInt(9);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getTbUhomeDoorBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeDoorList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.community_id,a.door_id,a.build_id,a.name,a.flag,a.description,a.create_time,a.update_time,a.door_id_str,a.unit_name"
                   " ,a.syn_time,a.door_type,a.status,a.ssid,a.deviceid,a.devicetype"
				   " FROM tb_uhome_door a"
				   " WHERE a.community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.door_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeDoorTab data;
						
            data.community_id = poxstrm.m_res->getInt(1);
            data.door_id      = poxstrm.m_res->getInt(2);
            data.build_id     = poxstrm.m_res->getInt(3);
            data.name         = poxstrm.m_res->getString(4);
            data.flag         = poxstrm.m_res->getInt(5);
            data.description  = poxstrm.m_res->getString(6);
            data.create_time  = poxstrm.m_res->getString(7);
            data.update_time  = poxstrm.m_res->getString(8);
            data.door_id_str  = poxstrm.m_res->getString(9);
            data.unit_name    = poxstrm.m_res->getString(10);
            data.syn_time     = poxstrm.m_res->getString(11);
            data.door_type    = poxstrm.m_res->getInt(12);
            data.status       = poxstrm.m_res->getInt(13);
            data.ssid         = poxstrm.m_res->getString(14);
            data.deviceid     = poxstrm.m_res->getString(15);
            data.devicetype   = poxstrm.m_res->getString(16);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getTbUhomeUserAccessBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeUserAccessList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.community_id,a.access_id,a.user_id,a.tel,a.build_id,a.status,a.start_time,a.end_time,a.create_person,a.create_time"
                   " ,a.door_id,a.user_type "
				   " FROM tb_uhome_user_access a"
				   " WHERE a.community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.access_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeUserAccessTab data;
						
            data.community_id  = poxstrm.m_res->getInt(1);
            data.access_id     = poxstrm.m_res->getInt(2);
            data.user_id       = poxstrm.m_res->getInt(3);
            data.tel           = poxstrm.m_res->getString(4);
            data.build_id      = poxstrm.m_res->getInt(5);
            data.status        = poxstrm.m_res->getInt(6);
            data.start_time    = poxstrm.m_res->getString(7);
            data.end_time      = poxstrm.m_res->getString(8);
            data.create_person = poxstrm.m_res->getString(9);
            data.create_time   = poxstrm.m_res->getString(10);
            data.door_id       = poxstrm.m_res->getInt(11);
            data.user_type     = poxstrm.m_res->getInt(12);


            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getTbUhomeUserAreaRelBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeUserAreaRelList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
    string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT rel_id,user_id,area_id,created_at,created_by"
				   " FROM tb_uhome_user_area_rel"
				   " where area_id in ";
        
        vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;
		
		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}

		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by rel_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeUserAreaRelTab data;
						
            data.rel_id     = poxstrm.m_res->getInt(1);
            data.user_id    = poxstrm.m_res->getInt(2);
            data.area_id    = poxstrm.m_res->getInt(3);
            data.created_at = poxstrm.m_res->getString(4);
            data.created_by = poxstrm.m_res->getInt(5);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getTbUhomeCarInfoBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomeCarInfoList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT a.community_id,a.car_id,a.house_id,a.user_name,a.room_no,a.car_select_flag,a.car_no,a.car_colour,a.car_brand,a.tel_no,a.eff_date,a.exp_date"
                   " ,a.create_date,a.operator_id,a.status,a.car_user_id,a.is_owner,a.build_id,a.unit_id,a.lock_status,a.black_flag,a.black_reason,a.black_start_time "
                   " ,a.black_end_time,a.car_type,a.car_no_colour,a.identity_card_upside,a.identity_card_backside,a.driving_license_upside,a.driving_license_backside"
				   " FROM tb_uhome_car_info a"
				   " WHERE a.community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by a.car_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeCarInfoTab data;
						
            data.community_id     = poxstrm.m_res->getInt(1);
            data.car_id           = poxstrm.m_res->getInt(2);
            data.house_id         = poxstrm.m_res->getInt(3);
            data.user_name        = poxstrm.m_res->getString(4);
            data.room_no          = poxstrm.m_res->getString(5);
            data.car_select_flag  = poxstrm.m_res->getInt(6);
            data.car_no           = poxstrm.m_res->getString(7);
            data.car_colour       = poxstrm.m_res->getString(8);
            data.car_brand        = poxstrm.m_res->getString(9);
            data.tel_no           = poxstrm.m_res->getString(10);
            data.eff_date         = poxstrm.m_res->getString(11);
            data.exp_date         = poxstrm.m_res->getString(12);
            data.create_date      = poxstrm.m_res->getString(13);
            data.operator_id      = poxstrm.m_res->getInt(14);
            data.status           = poxstrm.m_res->getInt(15);
            data.car_user_id      = poxstrm.m_res->getInt(16);
            data.is_owner         = poxstrm.m_res->getInt(17);
            data.build_id         = poxstrm.m_res->getInt(18);
            data.unit_id          = poxstrm.m_res->getInt(19);
            data.lock_status      = poxstrm.m_res->getInt(20);
            data.black_flag       = poxstrm.m_res->getInt(21);
            data.black_reason     = poxstrm.m_res->getString(22);
            data.black_start_time = poxstrm.m_res->getString(23);
            data.black_end_time   = poxstrm.m_res->getString(24);
    		data.car_type         = poxstrm.m_res->getInt(25);
            data.car_no_colour    = poxstrm.m_res->getString(26);
    		data.identity_card_upside = poxstrm.m_res->getString(27);
            data.identity_card_backside   = poxstrm.m_res->getString(28);
    		data.driving_license_upside     = poxstrm.m_res->getString(29);
            data.driving_license_baclkside    = poxstrm.m_res->getString(30);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getTbUhomePlaceAreaBatch(int db, long cursor, long max, vector<long>& idList, vecTbUhomePlaceAreaList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
    string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT parking_area_id,place_id,name,code,area_posi_nums,floor,area,parking_flag,charging_standard,status,description,thread_parking_area_id"
                   " ,permit_cards,create_time,create_user,update_time,update_user,parent_area_id"
				   " FROM tb_uhome_place_area where place_id in ";

        vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
        
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by parking_area_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
        
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomePlaceAreaTab data;
						
            data.parking_area_id        = poxstrm.m_res->getInt(1);
            data.place_id               = poxstrm.m_res->getInt(2);
            data.name                   = poxstrm.m_res->getString(3);
            data.code                   = poxstrm.m_res->getString(4);
            data.area_posi_nums         = poxstrm.m_res->getInt(5);
            data.floor                  = poxstrm.m_res->getString(6);
            data.area                   = poxstrm.m_res->getString(7);
            data.parking_flag           = poxstrm.m_res->getInt(8);
            data.charging_standard      = poxstrm.m_res->getString(9);
            data.status                 = poxstrm.m_res->getInt(10);
            data.description            = poxstrm.m_res->getString(11);
            data.thread_parking_area_id = poxstrm.m_res->getString(12);
            data.permit_cards           = poxstrm.m_res->getInt(13);
            data.create_time            = poxstrm.m_res->getString(14);
            data.create_user            = poxstrm.m_res->getInt(15);
            data.update_time            = poxstrm.m_res->getString(16);
            data.update_user            = poxstrm.m_res->getInt(17);
    		data.parent_area_id         = poxstrm.m_res->getInt(18);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getParkingLaneBatch(int db, long cursor, long max, vector<long>& idList, vecParkingLaneList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT community_id,lane_id,parking_area_id,door_id,place_id,lane_name,lane_code,third_lane_id,create_time,create_user,update_time"
                   " ,update_user,status,description"
				   " FROM parking_lane "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by lane_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuParkingLaneTab data;
						
            data.community_id    = poxstrm.m_res->getInt(1);
            data.lane_id         = poxstrm.m_res->getInt(2);
            data.parking_area_id = poxstrm.m_res->getInt(3);
            data.door_id         = poxstrm.m_res->getInt(4);
            data.place_id        = poxstrm.m_res->getInt(5);
            data.lane_name       = poxstrm.m_res->getString(6);
            data.lane_code       = poxstrm.m_res->getString(7);
            data.third_lane_id   = poxstrm.m_res->getString(8);
            data.create_time     = poxstrm.m_res->getString(9);
            data.create_user     = poxstrm.m_res->getInt(10);
            data.update_time     = poxstrm.m_res->getString(11);
            data.update_user     = poxstrm.m_res->getInt(12);
            data.status          = poxstrm.m_res->getInt(13);
            data.description     = poxstrm.m_res->getString(14);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getParkingDoorBatch(int db, long cursor, long max, vector<long>& idList, vecParkingDoorList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT community_id,door_id,place_id,sentry_id,parking_area_id,door_name,door_name,door_type,third_door_id,create_time,create_user,update_time,update_user"
                   " ,status,description"
				   " FROM parking_door "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by door_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuParkingDoorTab data;
						
            data.community_id       = poxstrm.m_res->getInt(1);
            data.door_id            = poxstrm.m_res->getInt(2);
            data.place_id           = poxstrm.m_res->getInt(3);
            data.sentry_id          = poxstrm.m_res->getInt(4);
            data.parking_area_id    = poxstrm.m_res->getInt(5);
            data.door_name          = poxstrm.m_res->getString(6);
            data.door_code          = poxstrm.m_res->getString(7);
            data.door_type          = poxstrm.m_res->getInt(8);
            data.third_door_id      = poxstrm.m_res->getString(9);
            data.create_time        = poxstrm.m_res->getString(10);
            data.create_user        = poxstrm.m_res->getInt(11);
            data.update_time        = poxstrm.m_res->getString(12);
            data.update_user        = poxstrm.m_res->getInt(13);
            data.status             = poxstrm.m_res->getInt(14);
            data.description        = poxstrm.m_res->getString(15);


            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getTbUhomeEquipmentAttrValRel(int db, long cursor, long max, vecTbUhomeEquipmentAttrValRelList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT equipment_attr_val_rel_id,equipment_attr_id,equipment_attr_val_id"
				   " FROM tb_uhome_equipment_attr_val_rel ";				   
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by equipment_attr_val_rel_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuTbUhomeEquipmentAttrValRelTab data;
						
            data.equipment_attr_val_rel_id = poxstrm.m_res->getInt(1);
            data.equipment_attr_id         = poxstrm.m_res->getInt(2);
            data.equipment_attr_val_id     = poxstrm.m_res->getInt(3);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getTbUhomeEquipmentAttrRelBatch(int db, long cursor, long max, vecTbUhomeEquipmentAttrRelList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT equipment_attr_val_rel_id,equipment_id,equipment_attr_id,organ_id,equipment_template_id"
				   " FROM tb_uhome_equipment_attr_rel ";

		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by equipment_attr_val_rel_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
						
            stuTbUhomeEquipmentAttrRelTab data;
            data.equipment_attr_val_rel_id = poxstrm.m_res->getInt(1);
            data.equipment_id              = poxstrm.m_res->getInt(2);
            data.equipment_attr_id         = poxstrm.m_res->getInt(3);
            data.organ_id                  = poxstrm.m_res->getInt(4);
            data.equipment_template_id     = poxstrm.m_res->getInt(5);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getBillParkingCardBatch(int db, long cursor, long max, vector<long>& idList, vecBillParkingCardList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT community_id,card_id,card_type_id,eff_date,exp_date,card_code,card_name,status,operator_id,create_date,update_time,status_change_time,use_eff_date"
                   " ,use_exp_date,seq_id,state,rel_nums,fix_parking,cust_id,channel,parking_id,place_id,apply_date,pay_month,hope_effect_date"
				   " FROM bill_parking_card "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by card_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuBillParkingCardTab data;
						
            data.community_id       = poxstrm.m_res->getInt(1);
            data.card_id            = poxstrm.m_res->getInt(2);
            data.card_type_id       = poxstrm.m_res->getInt(3);
            data.eff_date           = poxstrm.m_res->getString(4);
            data.exp_date           = poxstrm.m_res->getString(5);
            data.card_code          = poxstrm.m_res->getString(6);
            data.card_name          = poxstrm.m_res->getString(7);
            data.status             = poxstrm.m_res->getInt(8);
            data.operator_id        = poxstrm.m_res->getInt(9);
            data.create_date        = poxstrm.m_res->getString(10);
            data.update_time        = poxstrm.m_res->getString(11);         
            data.status_change_time = poxstrm.m_res->getString(12);             // 月卡状态改变时间
            data.use_eff_date       = poxstrm.m_res->getString(13);             // 月卡充值使用生效时间
            data.use_exp_date       = poxstrm.m_res->getString(14);             // 月卡充值使用失效时间
            data.seq_id             = poxstrm.m_res->getInt(15);                // 录入渠道
            data.state              = poxstrm.m_res->getInt(16);                // 费率ID
            data.rel_nums           = poxstrm.m_res->getInt(17);                // 月卡状态
            data.fix_parking        = poxstrm.m_res->getInt(18);                // 关联次数
            data.cust_id            = poxstrm.m_res->getInt(19);                // 是否固定车位
            data.channel            = poxstrm.m_res->getString(20);             // 业主ID
            data.parking_ids        = poxstrm.m_res->getString(21);             // 车位ID
            data.place_id           = poxstrm.m_res->getInt(22);                // 车场ID 
            data.apply_date         = poxstrm.m_res->getString(23);       
            data.pay_month          = poxstrm.m_res->getInt(24);   
            data.hope_effect_date   = poxstrm.m_res->getString(25);   



            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getParkingCardTypeAuthBatch(int db, long cursor, long max, vector<long>& idList, vecParkingCardTypeAuthList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT community_id,card_type_auth_id,card_type_id,lane_id,eff_date,exp_date,status,create_time,create_user,update_time,update_user,place_id,parking_area_id "
				   " FROM parking_card_type_auth "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by card_type_auth_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuParkingCardTypeAuthTab data;
						
            data.community_id      = poxstrm.m_res->getInt(1);
            data.card_type_auth_id = poxstrm.m_res->getInt(2);
            data.card_type_id      = poxstrm.m_res->getInt(3);
            data.lane_id           = poxstrm.m_res->getInt(4);
            data.eff_date          = poxstrm.m_res->getString(5);
            data.exp_date          = poxstrm.m_res->getString(6);
            data.status            = poxstrm.m_res->getInt(7);
            data.create_time       = poxstrm.m_res->getString(8);
            data.create_user       = poxstrm.m_res->getInt(9);
            data.update_time       = poxstrm.m_res->getString(10);
            data.update_user       = poxstrm.m_res->getInt(11);
            data.place_id          = poxstrm.m_res->getInt(12);
            data.parking_area_id   = poxstrm.m_res->getInt(13);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getParkingSentryBatch(int db, long cursor, long max, vector<long>& idList, vecParkingSentryList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT community_id,sentry_id,place_id,parking_area_id,sentry_name,sentry_code,status,third_sentry_id,description,create_time,create_user,update_time,update_user"
				   " FROM parking_sentry "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by sentry_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuParkingSentryTab data;
						
            data.community_id    = poxstrm.m_res->getInt(1);
            data.sentry_id       = poxstrm.m_res->getInt(2);
            data.place_id        = poxstrm.m_res->getInt(3);
            data.parking_area_id = poxstrm.m_res->getInt(4);
            data.sentry_name     = poxstrm.m_res->getString(5);
            data.sentry_code     = poxstrm.m_res->getString(6);
            data.status          = poxstrm.m_res->getInt(7);
            data.third_sentry_id = poxstrm.m_res->getString(8);
            data.description     = poxstrm.m_res->getString(9);
            data.create_time     = poxstrm.m_res->getString(10);
            data.create_user     = poxstrm.m_res->getInt(11);
            data.update_time     = poxstrm.m_res->getString(12);
            data.update_user     = poxstrm.m_res->getInt(13);


            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getEquipmentTemplateAttrBatch(int db, long cursor, long max, vector<long>& idList, vecEquipmentDtTemplateDetailAttrList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT organ_id,community_id,dt_template_detail_attr_id,dt_template_detail_id,equipment_inst_id,equipment_attr_id,equipment_attr_desc,default_val"
                   " ,is_select,weight,valid_type,valid_val"
				   " FROM equipment_dt_template_detail_attr "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by dt_template_detail_attr_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuEquipmentDtTemplateDetailAttrTab data;

            data.organ_id                   = poxstrm.m_res->getInt(1);
            data.community_id               = poxstrm.m_res->getInt(2);
            data.dt_template_detail_attr_id = poxstrm.m_res->getInt(3);
            data.dt_template_detail_id      = poxstrm.m_res->getInt(4);
            data.equipment_inst_id          = poxstrm.m_res->getInt(5);
            data.equipment_attr_id          = poxstrm.m_res->getInt(6);
            data.equipment_attr_desc        = poxstrm.m_res->getString(7);
            data.default_val                = poxstrm.m_res->getString(8);
            data.is_select                  = poxstrm.m_res->getInt(9);
            data.weight                     = poxstrm.m_res->getDouble(10);
            data.valid_type                 = poxstrm.m_res->getString(11);
            data.valid_val                  = poxstrm.m_res->getString(12);
            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getEquipThresholdAttrBatch(int db, long cursor, long max, vector<long>& idList, vecEquipmentThresHoldAttrList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT organ_id,community_id,thresholdl_attr_id,equipment_inst_id,equipment_attr_id,valid_type,valid_val,weight,status,alarm_type,con_time"
				   " FROM equipment_threshold_attr "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by thresholdl_attr_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuEquipmentThresHoldAttrTab data;
            
            data.organ_id           = poxstrm.m_res->getInt(1);
            data.community_id       = poxstrm.m_res->getInt(2);
            data.thresholdl_attr_id = poxstrm.m_res->getInt(3);
            data.equipment_inst_id  = poxstrm.m_res->getInt(4);
            data.equipment_attr_id  = poxstrm.m_res->getInt(5);
            data.valid_type         = poxstrm.m_res->getString(6);
            data.valid_val          = poxstrm.m_res->getString(7);
            data.weight             = poxstrm.m_res->getDouble(8);
            data.status             = poxstrm.m_res->getInt(9);
            data.alarm_type         = poxstrm.m_res->getInt(10);
            data.con_time           = poxstrm.m_res->getInt(11);
            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getCardTypeParkingRelBatch(int db, long cursor, long max, vecCardTypeParkingRelList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT id,card_type_id,place_id,parking_id,create_date,status,update_date,community_id"
				   " FROM parking_card_type_parking_rel ";
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
			stuCardTypeParkingRelTab data;
            
            data.rel_id          = poxstrm.m_res->getInt(1);
            data.card_type_id    = poxstrm.m_res->getInt(2);
            data.place_id        = poxstrm.m_res->getInt(3);
            data.parking_id      = poxstrm.m_res->getInt(4);
            data.create_date     = poxstrm.m_res->getString(5);
            data.status          = poxstrm.m_res->getInt(6);
            data.update_date     = poxstrm.m_res->getString(7);
            data.community_id    = poxstrm.m_res->getInt(8);
            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getTBUhomeFloorBatch(int db, long cursor, long max, vector<long>& idList, vecStuTbUhomeFloorList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT community_id,floor_id,floor_code,floor_name,build_id,unit_id,floor_status,e_floor_id"
				   " FROM tb_uhome_floor "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by floor_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuTbUhomeFloorTab data;
            
            data.community_id   = poxstrm.m_res->getInt(1);            
            data.floor_id       = poxstrm.m_res->getInt(2);       
            data.floor_code     = poxstrm.m_res->getString(3);
            data.floor_name     = poxstrm.m_res->getString(4);
            data.build_id       = poxstrm.m_res->getInt(5);
            data.unit_id        = poxstrm.m_res->getInt(6);
            data.status         = poxstrm.m_res->getInt(7);
            data.thirdFloorId   = poxstrm.m_res->getString(8);

            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getResLeaseBatch(int db, long cursor, long max, vector<long>& idList, vecStuResLeaseList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT community_id,res_id,res_code,res_file_code,res_name,res_type,res_style,build_area,used_area,bill_area,bill_mode,lease_mode,lease_mode,res_purpose"
                   " busi_status,res_status,lease_status,one_apartment_id,one_hall,one_room,one_toilet,one_direction,one_build_id,one_unit_id,one_floor_id,management_type"
				   " FROM res_lease "
				   " WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by res_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuResLeaseTab data;
            
            data.community_id   = poxstrm.m_res->getInt(1);            
            data.res_id         = poxstrm.m_res->getInt(2);
            data.res_code       = poxstrm.m_res->getString(3);
            data.res_file_code  = poxstrm.m_res->getString(4);
            data.res_name       = poxstrm.m_res->getString(5);
            data.res_type       = poxstrm.m_res->getInt(6);
            data.res_style      = poxstrm.m_res->getInt(7);
            data.build_area     = poxstrm.m_res->getString(8);
            data.used_area      = poxstrm.m_res->getString(9);
            data.bill_area      = poxstrm.m_res->getString(10);
            data.bill_mode      = poxstrm.m_res->getInt(11);
            data.lease_mode     = poxstrm.m_res->getInt(12);
            data.res_purpose    = poxstrm.m_res->getInt(13);
            data.busi_status    = poxstrm.m_res->getInt(14);
            data.res_status     = poxstrm.m_res->getInt(15);
            data.lease_status   = poxstrm.m_res->getInt(16);
            data.apartment_id   = poxstrm.m_res->getInt(17);
            data.hall           = poxstrm.m_res->getInt(18);
            data.room           = poxstrm.m_res->getInt(19);
            data.toilet         = poxstrm.m_res->getInt(20);
            data.direction      = poxstrm.m_res->getInt(21);
            data.build_id       = poxstrm.m_res->getInt(22);
            data.unit_id        = poxstrm.m_res->getInt(23);
            data.floor_id       = poxstrm.m_res->getInt(24);
            data.management_type= poxstrm.m_res->getInt(25);


            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

int servicedb::getAcctItemTypeBatch(int db, long cursor, long max, vecAcctItemTypeList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT acct_item_type_id,acct_item_type_name,acct_item_type_code,status"
				   " FROM tb_uhome_acct_item_type "
				   " WHERE organ_id = 1 ";
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by acct_item_type_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuAcctItemTypeTab data;
            
            data.AcctItemTypeId     = poxstrm.m_res->getInt(1);
            data.AcctItemTypeName   = poxstrm.m_res->getString(2);
            data.AcctItemTypeCode   = poxstrm.m_res->getString(3);
            data.status             = poxstrm.m_res->getInt(4);


            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;    
}

int servicedb::getFeeGroupTypeBatch(int db, long cursor, long max, vector<long>& idList, vecFeeGroupTypeList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT organ_id,fee_group_type_id,fee_group_type_name,group_code,status,crt_date,update_date,multi_biz"
				   " FROM tb_uhome_fee_group_type "
				   " WHERE organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by fee_group_type_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuFeeGroupTypeTab data;
            
            data.organId          = poxstrm.m_res->getInt(1);
            data.feeGroupTypeId   = poxstrm.m_res->getInt(2);
            data.feeGroupTypeName = poxstrm.m_res->getString(3);
            data.groupCode        = poxstrm.m_res->getString(4);
            data.status           = poxstrm.m_res->getInt(5);
            data.createTime       = poxstrm.m_res->getString(6);
            data.updateTime       = poxstrm.m_res->getString(7);
            data.multiBiz         = poxstrm.m_res->getInt(8);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;    
}

int servicedb::getFeeItemTypeBatch(int db, long cursor, long max, vector<long>& idList, vecFeeItemTypeList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT organ_id,fee_item_type_id,group_id,fee_item_type_name,fee_item_type_code,english_name,stuts,crt_date,tax_rate,rate_day,rate_month,exempt_days"
                   " ,lfee_rate,ltax_rate,lfee_mode,lfee_day_type,lfee_ref_type,lfee_precision,lfee_mod_method "
				   " FROM tb_uhome_fee_item_type "
				   " WHERE organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by fee_item_type_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuFeeItemTypeTab data;
            
            data.organId          = poxstrm.m_res->getInt(1);            
            data.feeItemTypeId    = poxstrm.m_res->getInt(2);
            data.groupId          = poxstrm.m_res->getInt(3);
            data.feeItemTypeName  = poxstrm.m_res->getString(4);
            data.feeItemTypeCode  = poxstrm.m_res->getString(5);
            data.englishName      = poxstrm.m_res->getString(6);
            data.status           = poxstrm.m_res->getInt(7);
            data.createTime       = poxstrm.m_res->getString(8);
            data.taxRate          = poxstrm.m_res->getDouble(9);
            data.rateDay          = poxstrm.m_res->getInt(10);
            data.rateMonth        = poxstrm.m_res->getInt(11);
            data.exemptDays       = poxstrm.m_res->getInt(12);
            data.lfeeRate         = poxstrm.m_res->getDouble(13);
            data.ltaxRate         = poxstrm.m_res->getDouble(14);
            data.lfeeMode         = poxstrm.m_res->getInt(15);
            data.lfeeDayType      = poxstrm.m_res->getInt(16);
            data.lfeeRefType      = poxstrm.m_res->getInt(17);
            data.lfeePrecision    = poxstrm.m_res->getInt(18);
            data.lfeeModMethod    = poxstrm.m_res->getInt(19);

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;     
}

int servicedb::getBillAcctFeeItemBatch(int db, long cursor, long max, const vector<long>& idList,vecBillAcctFeeItemList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = " SELECT seq_id,acct_item_type_id,fee_item_group_id,status,create_date"
				   " FROM bill_acct_fee_item where fee_item_group_id in  ";

        vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
        
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by seq_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuBillAcctFeeItemTab data;
            
            data.seqId           = poxstrm.m_res->getInt(1); 
            data.AcctItemTypeId  = poxstrm.m_res->getInt(2); 
            data.feeGroupTypeId  = poxstrm.m_res->getInt(3); 
            data.status          = poxstrm.m_res->getInt(4); 
            data.createTime      = poxstrm.m_res->getString(5); 

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;         
}

int servicedb::getPersonBlackWhiteBatch(int db, long cursor, long max, const vector<long>& idList,vecPersonBlackWhiteList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select id,community_id,person_name,person_type,status,obj_id,type,certi_type,certi_nbr,cust_phone,car_no,head_pic,eff_time,exp_time"
				   " from person_black_white "
				   " where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuPersonBlackWhiteTab data;
            
            data.id             = poxstrm.m_res->getInt(1);            
            data.community_id   = poxstrm.m_res->getInt(2);
            data.person_name    = poxstrm.m_res->getString(3);
            data.person_type    = poxstrm.m_res->getInt(4);
            data.status         = poxstrm.m_res->getInt(5);
            data.obj_id         = poxstrm.m_res->getInt(6);
            data.type           = poxstrm.m_res->getInt(7);
            data.certi_type     = poxstrm.m_res->getInt(8);
            data.certi_nbr      = poxstrm.m_res->getString(9);
            data.cust_phone     = poxstrm.m_res->getString(10);
            data.car_no         = poxstrm.m_res->getString(11);
            data.head_pic       = poxstrm.m_res->getString(12);
            data.eff_time       = poxstrm.m_res->getString(13);
            data.exp_time       = poxstrm.m_res->getString(14);


            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;       
}

//66-土地
int servicedb::getBlankBatch(int db, long cursor, long max, const vector<long>& idList,vecBlankList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select community_id,blank_id,e_blank_id,blank_code,blank_name,province,city,region,address,build_area,blank_status,resland_type,"
				   " land_price,the_no,approval_date,service_life,landuse_type,landuse,mode_oper,acreage,land_rate,is_certificate,start_date,end_date,"
				   " redline_area,lease_status"
				   " from tb_uhome_blank "
				   " where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by blank_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuBlankTab data;

			data.community_id		= poxstrm.m_res->getInt(1);		//项目id
			data.blank_id			= poxstrm.m_res->getInt(2);		//土地Id
			data.third_blank_id		= poxstrm.m_res->getString(3);	//第三方土地Id
			data.blank_code			= poxstrm.m_res->getString(4);	//土地编码
			data.blank_name			= poxstrm.m_res->getString(5);	//土地名称
			data.province			= poxstrm.m_res->getInt(6);		//所在省
			data.city				= poxstrm.m_res->getInt(7);		//所在市
			data.region				= poxstrm.m_res->getInt(8);		//所在区
			data.address			= poxstrm.m_res->getString(9);	//土地地址
			data.build_area			= poxstrm.m_res->getString(10);	//土地面积
			data.blank_status		= poxstrm.m_res->getInt(11);	//土地状态
			data.resland_type		= poxstrm.m_res->getInt(12);	//资源土地分类
			data.land_price			= poxstrm.m_res->getString(13);	//交地价
			data.the_no				= poxstrm.m_res->getString(14);	//土地宗地号
			data.approval_date		= poxstrm.m_res->getInt(15);	//批准日期
			data.service_life		= poxstrm.m_res->getString(16);	//使用年限
			data.landuse_type		= poxstrm.m_res->getInt(17);	//用途分类
			data.landuse			= poxstrm.m_res->getInt(18);	//土地用途
			data.mode_oper			= poxstrm.m_res->getInt(19);	//经营方式
			data.acreage			= poxstrm.m_res->getString(20);	//计容面积
			data.land_rate			= poxstrm.m_res->getString(21);	//容积率
			data.is_certificate		= poxstrm.m_res->getInt(22);	//是否拥有土地证
			data.start_date			= poxstrm.m_res->getInt(23);	//开始日期
			data.end_date			= poxstrm.m_res->getInt(24);	//终止日期
			data.redline_area		= poxstrm.m_res->getString(25);	//红线面积
			data.lease_status		= poxstrm.m_res->getInt(26);	//0:不可租 1:可租
	            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;  
}

//67-公共区域
int servicedb::getPubAreaBatch(int db, long cursor, long max, const vector<long>& idList,vecPubAreaList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select community_id,pubarea_id,e_pubarea_id,pubarea_code,pubarea_name,pubarea_type,pub_area,pubarea_status"
				   " from tb_uhome_pubarea "
				   " where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by pubarea_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuPubAreaTab data;

			data.community_id		= poxstrm.m_res->getInt(1);		//项目id
			data.pubarea_id			= poxstrm.m_res->getInt(2);		//公共区域Id
			data.third_pubarea_id	= poxstrm.m_res->getString(3);	//第三方公共区域Id
			data.pubarea_code		= poxstrm.m_res->getString(4);	//公共区域编码
			data.pubarea_name		= poxstrm.m_res->getString(5);	//公共区域名称
			data.pubarea_type		= poxstrm.m_res->getInt(6);		//公共区域类型
			data.pub_area			= poxstrm.m_res->getString(7);	//公共区域面积
			data.pubarea_status		= poxstrm.m_res->getInt(8);		//状态
	            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

//68-场地资源
int servicedb::getFieldBatch(int db, long cursor, long max, const vector<long>& idList,vecFieldList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select community_id,field_id,e_field_id,field_code,field_name,field_area,field_type,working_desc,field_desc,field_state,lease_status"
				   " from tb_uhome_field "
				   " where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by field_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuFieldTab data;

			data.community_id	= poxstrm.m_res->getInt(1);		//项目id
			data.field_id		= poxstrm.m_res->getInt(2);		//场地Id
			data.third_field_id	= poxstrm.m_res->getString(3);	//第三方场地Id
			data.field_code		= poxstrm.m_res->getString(4);	//场地CODE
			data.field_name		= poxstrm.m_res->getString(5);	//场地名称
			data.field_area		= poxstrm.m_res->getDouble(6);	//占地面积
			data.field_type		= poxstrm.m_res->getInt(7);		//场地类型名称
			data.working_desc	= poxstrm.m_res->getString(8);	//营业时间描述
			data.field_desc		= poxstrm.m_res->getString(9);	//场地备注
			data.field_state	= poxstrm.m_res->getInt(10);	//场地状态
			data.lease_status	= poxstrm.m_res->getInt(11);	//0:不可租 1:可租
	            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;  
}

//69-广告位资源
int servicedb::getBillboardBatch(int db, long cursor, long max, const vector<long>& idList,vecBillboardList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select community_id,billboard_id,e_billboard_id,billboard_code,billboard_name,billboard_type,billboard_nature,billboard_spec,"
				   " billboard_state,develop_type,billboard_desc,lease_status"
				   " from tb_uhome_billboard "
				   " where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by billboard_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuBillboardTab data;

			data.community_id= poxstrm.m_res->getInt(1);			//项目id
			data.billboard_id= poxstrm.m_res->getInt(2);			//广告位Id
			data.third_billboard_id= poxstrm.m_res->getString(3);	//第三方广告位Id
			data.billboard_code= poxstrm.m_res->getString(4);		//广告位CODE
			data.billboard_name= poxstrm.m_res->getString(5);		//广告位名称
			data.billboard_type= poxstrm.m_res->getInt(6);			//广告位类型名称
			data.billboard_nature= poxstrm.m_res->getInt(7);		//广告位性质
			data.billboard_spec= poxstrm.m_res->getString(8);		//规格尺寸
			data.billboard_state= poxstrm.m_res->getInt(9);			//广告位状态
			data.develop_type= poxstrm.m_res->getString(10);		//招商类别
			data.billboard_desc= poxstrm.m_res->getString(11);		//广告位备注
			data.lease_status= poxstrm.m_res->getInt(12);			//0:不可租 1:可租
            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getDoorAdminUserAccess(int db, long cursor, long max, const vector<long> &idList, vecDoorAdminUserAccessTabList &dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};

	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	try
	{
		sql_name = "select"
				   " ACCESS_ID, DOOR_ID, USER_ID, ORGAN_ID, community_id,"
				   " `STATUS`, START_TIME, END_TIME"
				   " from door_adminuser_access"
				   " where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}

		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by ACCESS_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}

		LOG_INFO("sql_name=[%s] ",sql_name.c_str());

		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}

		while(poxstrm.m_res->next())
		{
			stDoorAdminUserAccess data;
			data.accessId = poxstrm.m_res->getString(1); //授权标识
			data.doorId = poxstrm.m_res->getString(2); //门禁标识
			data.userId = poxstrm.m_res->getString(3); //员工标识
			data.organId = poxstrm.m_res->getString(4); //组织机构ID
			data.communityId = poxstrm.m_res->getString(5); //所属项目
			data.status = poxstrm.m_res->getString(6); //状态  1：正在使用 2：禁用 -1：删除
			data.startTime = poxstrm.m_res->getString(7); //生效时间，格式 yy-mm-dd hh:MM-ss
			data.endTime = poxstrm.m_res->getString(8); //失效时间，格式 yy-mm-dd hh:MM-ss

			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}

	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getDoorUserAccessFull(int db, long cursor, long max, const vector<long> &idList, vecDoorUserAccessFullTabList &dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};

	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	try
	{
		sql_name = "select"
				   " ACCESS_ID, DOOR_ID, door_type, NAME, FLAG,"
				   " ssid, deviceid, devicetype, USER_ID, cust_id,"
				   " cust_name, cust_type, TEL, COMMUNITY_ID, COMMUNITY_Name,"
				   " BUILD_ID, BUILD_Name, unit_id, unit_name, house_id,"
				   " room_no, STATUS, START_TIME, END_TIME, CREATE_PERSON,"
				   " CREATE_TIME"
				   " from door_user_access_full"
				   " where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}

		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by ACCESS_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}

		LOG_INFO("sql_name=[%s] ",sql_name.c_str());

		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}

		while(poxstrm.m_res->next())
		{
			stDoorUserAccessFullTab data;
			data.accessId = poxstrm.m_res->getString(1);	//授权标识
			data.doorId = poxstrm.m_res->getString(2);		//门禁ID
			data.doorType = poxstrm.m_res->getString(3);	//授权门禁类型 1:普通门 2：蓝牙门 3：二维码门 4：人脸识别门
			data.name = poxstrm.m_res->getString(4);		//授权门禁名称
			data.flag = poxstrm.m_res->getString(5);		//授权门禁标识 0表示大门 1表示楼栋门禁
			data.ssid = poxstrm.m_res->getString(6);		//授权门禁设备的ssid
			data.deviceid = poxstrm.m_res->getString(7);	//授权门禁设备的id
			data.devicetype = poxstrm.m_res->getString(8); //授权门禁设备类型 1: 优家园 2: 亲邻科技 3: 新设备 4: 大豪科技 5: 智锁ikey
			data.userId = poxstrm.m_res->getString(9);		//授权用户ID
			data.custId = poxstrm.m_res->getString(10);		//授权客户ID
			data.custName = poxstrm.m_res->getString(11);	//授权客户姓名
			data.custType = poxstrm.m_res->getString(12);	//授权客户类型 查看类型
			data.tel = poxstrm.m_res->getString(13);		//授权客户手机号
			data.communityId = poxstrm.m_res->getString(14); //项目标识
			data.communityName = poxstrm.m_res->getString(15); //授权项目名称
			data.buildId = poxstrm.m_res->getString(16);	//楼栋标识
			data.buildName = poxstrm.m_res->getString(17);	//授权楼栋名称
			data.unitId = poxstrm.m_res->getString(18);		//授权单元ID
			data.unitName = poxstrm.m_res->getString(19);	//授权单元名称
			data.houseId = poxstrm.m_res->getString(20);	//授权客户房屋ID
			data.roomNo = poxstrm.m_res->getString(21);		//授权客户房屋号
			data.status = poxstrm.m_res->getString(22);		//状态 1：正在使用 2：禁用 -1：删除
			data.startTime = poxstrm.m_res->getString(23);	// 开始时间
			data.endTime = poxstrm.m_res->getString(24);	//结束时间
			data.createPerson = poxstrm.m_res->getString(25);//授权人
			data.createTime = poxstrm.m_res->getString(26);	//授权时间

			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}

	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getCustVisitLog(int db, long cursor, long max, const vector<long> &idList, vecstCustVisitLogTabList &dataList)
{
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};

	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	try
	{
		sql_name = "select"
				   " CUST_VISIT_ID, CUST_ID, CUST_NAME, CUST_PHONE, CARD_TYPE,"
				   " CARD_NBR, VISIT_CUST_ID, VISIT_CUST_NAME, VISIT_PERSON_TYPE, VISIT_CUST_PHONE,"
				   " VISIT_HOUSE_ID, VISIT_BEGIN_TIME, VISIT_END_TIME, CRT_TIME, VISIT_NOTE,"
				   " VISIT_DESC, LEAVE_TIME, COMMUNITY_ID, CAR_ID, CAR_NBR,"
				   " car_brand, car_color, MARK_IN_USER_ID, MARK_OUT_USER_ID, BOOK_TIME,"
				   " DOOR_IDS, TOTAL_NUM, FACE_PATH"
				   " from cust_visit_log"
				   " where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}

		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by CUST_VISIT_ID asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}

		LOG_INFO("sql_name=[%s] ",sql_name.c_str());

		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}

		while(poxstrm.m_res->next())
		{
			stCustVisitLogTab data;
			data.custVisitId = poxstrm.m_res->getString(1);	//访问信息ID
			data.custId = poxstrm.m_res->getString(2);	//客户ID
			data.custName = poxstrm.m_res->getString(3);	//访客姓名
			data.custPhone = poxstrm.m_res->getString(4);	//访客手机号码
			data.cardType = poxstrm.m_res->getString(5);	//访客证件类型
			data.cardNbr = poxstrm.m_res->getString(6);	//访客证件号码
			data.visitCustId = poxstrm.m_res->getString(7);	//访问客户ID
			data.visitCustName = poxstrm.m_res->getString(8);	//访问客户姓名
			data.visitPersonType = poxstrm.m_res->getString(9);	//访问客户性质:1-个人客户2-企业客户
			data.visitCustPhone = poxstrm.m_res->getString(10);	//访问客户手机号
			data.visitHouseId = poxstrm.m_res->getString(11);	//访问房间号
			data.visitBeginTime = poxstrm.m_res->getString(12);	//访问开始时间
			data.visitEndTime = poxstrm.m_res->getString(13);	//访问结束时间
			data.crtTime = poxstrm.m_res->getString(14);	//COMMENT
			data.visitNote = poxstrm.m_res->getString(15);	//来访事宜
			data.visitDesc = poxstrm.m_res->getString(16);	//备注
			data.leaveTime = poxstrm.m_res->getString(17);	//离场时间
			data.communityId = poxstrm.m_res->getString(18);	//小区ID
			data.carId = poxstrm.m_res->getString(19);	//访客车辆id
			data.carNbr = poxstrm.m_res->getString(20);	//访客车辆号码
			data.carBrand = poxstrm.m_res->getString(21);	//访客车辆品牌
			data.carColor = poxstrm.m_res->getString(22);	//访客车辆颜色
			data.markInUserId = poxstrm.m_res->getString(23);	//进入登记人(员工ID)
			data.markOutUserId = poxstrm.m_res->getString(24);	//离开登记人(员工ID)
			data.bookTime = poxstrm.m_res->getString(25);	//预约访问时间
			data.doorIds = poxstrm.m_res->getString(26);	//门禁ID中间逗号分割
			data.totalNum = poxstrm.m_res->getString(27);	//访客可通行次数
			data.facePath = poxstrm.m_res->getString(28);	//人脸头像地址

			dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}

	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}


//POST73-岗位信息
int servicedb::getPostBatch(int db, long cursor, long max, const vector<long>& idList,vecPostList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select post_id,organ_id,post_name,post_code,parent_post_id,post_type,responsibilities,level,post_desc,status,create_by,"
				   " create_time,update_by,update_time"
				   " from tb_uhome_post "
				   " where organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by level asc, post_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuPostTab data;
			data.post_id= poxstrm.m_res->getInt(1);			//岗位Id
			data.organ_id= poxstrm.m_res->getInt(2);		//组织机构Id
			data.post_name= poxstrm.m_res->getString(3);	//岗位名称
			data.post_code= poxstrm.m_res->getString(4);	//岗位编码
			data.parent_post_id= poxstrm.m_res->getInt(5);	//上级岗位/岗位大类
			data.post_type= poxstrm.m_res->getInt(6);		//岗位类型
			data.responsibilities= poxstrm.m_res->getString(7);	//岗位职责
			data.level= poxstrm.m_res->getInt(8);				//岗位级别
			data.post_desc= poxstrm.m_res->getString(9);		//岗位概述
			data.status= poxstrm.m_res->getInt(10);				//岗位状态 0启用 1禁用
			data.create_by= poxstrm.m_res->getInt(11);			//创建人
			data.create_time= poxstrm.m_res->getString(12);		//创建时间
			data.update_by= poxstrm.m_res->getInt(13);			//修改人
			data.update_time= poxstrm.m_res->getString(14);		//修改时间
	 
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

//POST74-人员与岗位关系
int servicedb::getUserPostRelBatch(int db, long cursor, long max, const vector<long>& idList,vecUserPostRelList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }

	
	try
	{		
		sql_name = "select rel_id,user_Id,post_id,create_by,create_time"
				   " from user_post_rel"
				   " where post_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by rel_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuUserPostRelTab data;

			data.rel_id= poxstrm.m_res->getInt(1);			//关系Id
			data.user_id= poxstrm.m_res->getInt(2);			//用户Id
			data.post_id= poxstrm.m_res->getInt(3);			//岗位id
			data.create_by= poxstrm.m_res->getInt(4);		//创建人
			data.create_time= poxstrm.m_res->getString(5);	//创建时间
            
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}

//75-设备属性与组织机构关系表
int servicedb::getEquipmentAttrOrganRelBatch(int db, long cursor, long max, const vector<long>& idList,vecEquipmentAttrOrganRelList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select equipment_attr_organ_rel_id,equipment_id,equipment_attr_id,organ_id,crt_time,equipment_attr_src_type,check_type,"
				   " community_type,default_val,default_flag,equipment_name,equipment_attr_name,organ_name,equipment_attr_type,export"
				   " from equipment_attr_organ_rel "
				   " where organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by equipment_attr_organ_rel_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuEquipmentAttrOrganRelTab data;
			data.equipment_attr_organ_rel_id = poxstrm.m_res->getString(1);
			data.equipment_id = poxstrm.m_res->getString(2);
			data.equipment_attr_id = poxstrm.m_res->getString(3);
			data.organ_id = poxstrm.m_res->getString(4);
			data.crt_time = poxstrm.m_res->getString(5);
			data.equipment_attr_src_type = poxstrm.m_res->getString(6);
			data.check_type = poxstrm.m_res->getString(7);			//1为巡检,2为保养,3巡检保养都适用
			data.community_type = poxstrm.m_res->getString(8);		//适用业态,多个业态中间以逗号分隔
			data.default_val = poxstrm.m_res->getString(9); 		//属性默认值
			data.default_flag = poxstrm.m_res->getString(10);		//是否默认1默认0不默认
			data.equipment_name = poxstrm.m_res->getString(11); 	//设备名称
			data.equipment_attr_name = poxstrm.m_res->getString(12); //属性名称
			data.organ_name = poxstrm.m_res->getString(13); 		 //组织机构名称
			data.equipment_attr_type = poxstrm.m_res->getString(14); //属性类型
			data.str_export = poxstrm.m_res->getString(15); 		 //0不可导 1 可导出

            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;

}

//76-设备类型与组织机构关系
int servicedb::getEquipmentOrganRelBatch(int db, long cursor, long max, const vector<long>& idList,vecEquipmentOrganRelList& dataList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	char tbuf[128] = {0};
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select equipment_organ_rel_id,equipment_id,organ_id,crt_time,organ_name,equipment_name,up_node_id,up_node_name,equipment_code_type,"
				   " equipment_ids,equipment_names,copy_equipment_id"
				   " from equipment_organ_rel "
				   " where organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		if(cursor >= 0 && max > 0)
		{
			snprintf(tbuf,sizeof(tbuf) - 1," order by equipment_organ_rel_id asc limit %ld,%ld",cursor,max);
			sql_name += tbuf;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{			
            stuEquipmentOrganRelTab data;
			data.equipment_organ_rel_id = poxstrm.m_res->getString(1);
			data.equipment_id = poxstrm.m_res->getString(2);
			data.organ_id = poxstrm.m_res->getString(3);
			data.crt_time = poxstrm.m_res->getString(4);
			data.organ_name = poxstrm.m_res->getString(5);		//组织机构名称
			data.equipment_name = poxstrm.m_res->getString(6);	//设备名称
			data.up_node_id = poxstrm.m_res->getString(7);		//上级节点id，物业下第一级节点，up_node_id为-1
			data.up_node_name = poxstrm.m_res->getString(8);	//上级节点名称',
			data.equipment_code_type = poxstrm.m_res->getString(9); //设备管控类别
			data.equipment_ids = poxstrm.m_res->getString(10);		//上级及本级equipment_id拼成的字符串
			data.equipment_names = poxstrm.m_res->getString(11);	//当前节点全名称
			data.copy_equipment_id = poxstrm.m_res->getString(12);	//复制来源设备类型id
	 
            dataList.push_back(data);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE cursor=[%ld] max=[%ld] dataList.size=[%d]",cursor,max,dataList.size());
	return SYS_ERR_SUCCESS;
}


//定向推送end

//根据parking_id获取cust_house_rel_id
int servicedb::getCustHouseRelIdByParkingId(int db,long iParkingId, long &iCustHouseRelId)
{
	proxStream poxstrm;
	string sql_name = "";
		
	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	try
	{		
		sql_name = "select b.cust_house_rel_id "
				   "from cust_house_parking_rel b "
				   "where b.parking_id = ? and b.status = 1";
		
		LOG_INFO("sql_name=[%s] b.parking_id=[%ld]",sql_name.c_str(),iParkingId);
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_pstmt->setInt(1,iParkingId);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}
		
		while(poxstrm.m_res->next())
		{	
			iCustHouseRelId = poxstrm.m_res->getInt(1);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE iCustHouseRelId=[%ld]",iCustHouseRelId);
	return SYS_ERR_SUCCESS;
}


//根据cust_house_rel_id获取cust_id
int servicedb::getCustIdByCustHouseRelId(int db, long &iCustHouseRelId, long iCustId)
{
	proxStream poxstrm;
	string sql_name = "";
		
	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	try
	{		
		sql_name = "select distinct a.cust_id "
				   "from cust_house_rel a "
				   "where a.cust_house_rel_id = ?";
		
		LOG_INFO("sql_name=[%s] a.cust_house_rel_id=[%ld]",sql_name.c_str(),iCustHouseRelId);
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_pstmt->setInt(1,iCustHouseRelId);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}
		
		while(poxstrm.m_res->next())
		{	
			iCustId = poxstrm.m_res->getInt(1);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE iCustId=[%ld]",iCustId);
	return SYS_ERR_SUCCESS;
}

//根据baseCode、areaCode获取organId列表
int servicedb::getOrganIdsByBaseCodeAreaCode(int db,const string& baseCode,const string& areaCode, vector<long>& organIdList)
{
    proxStream poxstrm;
	string sql_name = "";
	sql::Connection *connect = multidb::MySQLDBPool::GetMySQLPool()->GetConnection(db);
	if(NULL == connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}
	connect->setAutoCommit(true);
	
	try
	{		
		sql_name = "select distinct b.organ_id from main_data_area a, main_subscribe b, main_drive_system c "
				   "where a.data_area_id = b.data_area_id and b.systemid = c.systemid "
				   "and b.status = 1 and b.data_status = 1 and a.status = 1 and c.status = 1 "
				   "and c.syscode = ? and a.area_code = ? ";
		
		//LOG_INFO("sql_name=[%s] c.syscode=[%s] a.area_code=[%s] ",sql_name.c_str(),baseCode.c_str(),areaCode.c_str());
		
		poxstrm.m_pstmt = connect->prepareStatement(sql_name);
		poxstrm.m_pstmt->setString(1, baseCode.c_str());
        poxstrm.m_pstmt->setString(2, areaCode.c_str());
		
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			long organId =  poxstrm.m_res->getInt(1);
			
            organIdList.push_back(organId);
		}
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(db, connect);
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(db, connect);
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(db, connect);
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	//LOG_INFO("LEAVE organIdList.size=[%d]",organIdList.size());
	return SYS_ERR_SUCCESS;

}

//根据organId列表获取organCode列表
int servicedb::getOrganCodesByOrganIds(int db,const vector<long>& organIds,set<string>& organCodes)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select distinct d.organ_code "
				   "from organ_rel d "
				   "where d.organ_id in ";

		vecIdsToQueryString(organIds, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		//LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			string organCode = "";
			organCode.assign(poxstrm.m_res->getString(1));
			
            organCodes.insert(organCode);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	//LOG_INFO("LEAVE organCodes.size=[%d]",organCodes.size());
	return SYS_ERR_SUCCESS;
	
}

//根据communityId列表获取CUST_HOUSE_REL_ID列表
int servicedb::getCustHouseRelIdsByCommunityIds(int db,vector<long>& idList,vector<long>& retList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "SELECT distinct b.CUST_HOUSE_REL_ID "
				   "FROM cust_house_rel b "
				   "WHERE community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			long retId =  poxstrm.m_res->getInt(1);
			
            retList.push_back(retId);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE retList.size=[%d]",retList.size());
	return SYS_ERR_SUCCESS;
	
}

//根据communityId列表获取area_id列表
int servicedb::getAreaIdsByCommunityIds(int db,vector<long>& idList,vector<long>& retList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select distinct area_id "
				   "from tb_uhome_area "
				   "where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			long retId =  poxstrm.m_res->getInt(1);
			
            retList.push_back(retId);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE retList.size=[%d]",retList.size());
	return SYS_ERR_SUCCESS;
	
}

//根据communityId列表获取place_id列表
int servicedb::getPlaceIdsByCommunityIds(int db,vector<long>& idList,vector<long>& retList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select distinct place_id "
				   "from tb_uhome_parking_place "
				   "where community_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			long retId =  poxstrm.m_res->getInt(1);
			
            retList.push_back(retId);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE retList.size=[%d]",retList.size());
	return SYS_ERR_SUCCESS;
	
}

//根据communityId列表获取fee_group_type_id列表
int servicedb::getFeeGroupTypeIdsByOrganIds(int db,vector<long>& idList,vector<long>& retList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select distinct fee_group_type_id "
				   "from tb_uhome_fee_group_type "
				   "where organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			long retId =  poxstrm.m_res->getInt(1);
			
            retList.push_back(retId);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE retList.size=[%d]",retList.size());
	return SYS_ERR_SUCCESS;

}

//根据organId列表获取post_id列表
int servicedb::getPostIdsByOrganIds(int db,vector<long>& idList,vector<long>& retList)
{
    proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
		
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	try
	{		
		sql_name = "select distinct post_id "
				   "from tb_uhome_post "
				   "where organ_id in ";

		vecIdsToQueryString(idList, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			long retId =  poxstrm.m_res->getInt(1);
			
            retList.push_back(retId);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE retList.size=[%d]",retList.size());
	return SYS_ERR_SUCCESS;

}

//根据postId列表获取organId
int servicedb::getOrganIdByPostId(int db,long postId,long& organId)
{
	proxStream poxstrm;
	string sql_name = "";
		
	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	try
	{		
		sql_name = "select organ_id from tb_uhome_post where post_id = ?";
		
		LOG_INFO("sql_name=[%s] post_id=[%ld]",sql_name.c_str(),postId);
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_pstmt->setInt(1,postId);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}
		
		if(poxstrm.m_res->next())
		{	
			organId = poxstrm.m_res->getInt(1);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	//LOG_INFO("LEAVE post_id=[%ld] organId=[%d]",postId,organId);
	return SYS_ERR_SUCCESS;

}

//根据字典ID查询字段名称
int servicedb::getOrganDictionaryById(long dictId, string& dictName)
{
	proxStream poxstrm;
	string sql_name = "";
		
	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	try
	{		
		sql_name = "select DICT_NAME from organ_dictionary where DICT_ID = ?";
		
		LOG_INFO("sql_name=[%s] DICT_ID=[%ld]",sql_name.c_str(),dictId);
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_pstmt->setInt(1,dictId);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}
		
		if(poxstrm.m_res->next())
		{	
			dictName = poxstrm.m_res->getString(1);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE DICT_ID=[%ld] dictName=[%s]",dictId,dictName.c_str());
	return SYS_ERR_SUCCESS;
}

//根据organId查询organCode
int servicedb::getOrganCodeByOrganId(long organId, string& organCode)
{	
	if(NULL == m_connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}

	proxStream poxstrm;
	string sql_name = "";
	
	try
	{		
		sql_name = "select a.organ_code "
			       "from organ_rel a left join organ b on a.ORGAN_ID = b.ORGAN_ID "
			       "where a.ORGAN_ID = ? and b.STATUS = 1";
		
		LOG_INFO("sql_name=[%s] ORGAN_ID=[%ld]",sql_name.c_str(),organId);
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);
		poxstrm.m_pstmt->setInt(1,organId);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
		if(!poxstrm.m_res)
		{
			 LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
			 return SYS_DB_QUERY_FAILED;
		}
		
		if(poxstrm.m_res->next())
		{	
			organCode = poxstrm.m_res->getString(1);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE organId=[%ld] organCode=[%s]",organId,organCode.c_str());
	return SYS_ERR_SUCCESS;
}

//根据organCode查询本级及子级organId
int servicedb::getOrganIdsByOrganCode(string& organCode,vector<long>& idList)
{	
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }

	proxStream poxstrm;
	string sql_name = "";
	
	try
	{		
		sql_name = "select distinct a.ORGAN_ID "
				   "from organ_rel a left join organ b on a.ORGAN_ID = b.ORGAN_ID "
				   "where a.organ_code like '" +organCode + "%%'" + " and b.STATUS = 1";
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			long organId =  poxstrm.m_res->getInt(1);		
            idList.push_back(organId);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE idList.size=[%d]",idList.size());
	return SYS_ERR_SUCCESS;
}

//根据organId列表查询CommunityId列表
int servicedb::getCommunityIdsByOrganIds(vector<long>& organIds,vector<long>& idList)
{	
	if(NULL == m_connect)
    {
		LOG_ERROR("connect exception");
        return SYS_DB_DISCONNECT;
    }
	
	proxStream poxstrm;
	string sql_name = "";
	string sQuery = "";
	
	try
	{		
        sql_name = "select distinct a.COMMUNITY_ID "
				   "from organ_com_rel a "
				   "where a.virtua_organ_id in ";

		vecIdsToQueryString(organIds, sQuery);
		sql_name += sQuery;

		if(sQuery.length() == 0)
		{
			LOG_ERROR("sql error sQuery.length = 0");
			return SYS_ERR_PARA_INVALID;
		}

		sql_name += " and a.status = 1";
		
		LOG_INFO("sql_name=[%s] ",sql_name.c_str());
		
		poxstrm.m_pstmt = m_connect->prepareStatement(sql_name);	
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();
        if(!poxstrm.m_res)
        {
             LOG_ERROR("servicedb::initworkshift query [SERVICE_LOAD_WORKSHIFT] failed errorcode[%d] ",m_connect->getWarnings()->getErrorCode());
             return SYS_DB_QUERY_FAILED;
        }
		
		while(poxstrm.m_res->next())
		{	
			long communityId =  poxstrm.m_res->getInt(1);	
            idList.push_back(communityId);
		}
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		return SYS_DB_QUERY_UNKNOWERR;
	}
		
	LOG_INFO("LEAVE idList.size=[%d]",idList.size());
	return SYS_ERR_SUCCESS;
}

int servicedb::getAllSubOrganId(vector<long> &organIds)
{
	sql::Connection *connect = multidb::MySQLDBPool::GetMySQLPool()->GetConnection(DB_NUM2);
	if(NULL == connect)
	{
		LOG_ERROR("connect exception");
		return SYS_DB_DISCONNECT;
	}
	connect->setAutoCommit(true);

	proxStream poxstrm;
	string sql_name = "";

	try
	{
		// 查询订阅表获取organ_code
		sql_name = "select distinct a.organ_id from main_subscribe a, main_data_area b"
						" where a.data_area_id = b.data_area_id and a.data_status = 1 and a.status = 1 ";

		poxstrm.m_pstmt = connect->prepareStatement(sql_name);
		poxstrm.m_res = poxstrm.m_pstmt->executeQuery();

		while(poxstrm.m_res->next())
		{
			organIds.push_back(poxstrm.m_res->getInt(1));
		}
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
	}
	catch(SQLException& e)
	{
		LOG_ERROR("exception error[%d] errmsg[%s]",e.getErrorCode(),e.what());
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
		return SYS_DB_QUERY_FAILED;
	}
	catch (...)
	{
		LOG_ERROR("exception");
		multidb::MySQLDBPool::GetMySQLPool()->FreeConnection(DB_NUM2, connect);
		return SYS_DB_QUERY_UNKNOWERR;
	}

	return SYS_ERR_SUCCESS;
}

