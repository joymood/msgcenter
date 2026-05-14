#ifndef ___C_DATACACHE_H___  
#define ___C_DATACACHE_H___  

#include <memory>  
#include <vector>
#include <string>
#include <set>
#include <map>
#include <unordered_map>
#include "EntryProtocol.pb.h"
#include "singleton.h"


using namespace std;

struct MainDriveSystem
{
	long	systemId;
	string	syscode;
	long	organId;
};

struct MainSubscribe
{
	long 	areaId;
	long	systemId;
	long 	organId;
};


using PtrMainSubscribe = std::shared_ptr<MainSubscribe>;


struct MainDataConfigArea
{
	string 	tableName;		//表名称
	string	tableKey;		//表主键
	string 	organField;		//机构表字段
	int		organFieldType;	//机构类型 0.组织机构 1.项目
	int		relation;		//关联了其他表：0否 1是
};

using PtrMDCA = std::shared_ptr<MainDataConfigArea>;


class MainDataConfigField
{
public:
	MainDataConfigField() = default;
	~MainDataConfigField();
	int AddField(const string &tablename, const string &tablefield,const string &push_field);
	
public:
	string tableName;		//数据分域主表
	set<string> fieldSet; 	//主表字段监控变化，但字段内容不推送
	unordered_map<string,unordered_map<string,string> >	mmField; //table_name --> [table_field-> push_field_name] //兼容一个数据分域对应多个表	
};

using PtrMDCF = std::shared_ptr<MainDataConfigField>;

struct MainRelField
{
	string mainField;
	string relField;
};

class MainDataConfigRel
{
public:
	MainDataConfigRel() = default;
	~MainDataConfigRel();
	int AddField(const string &reltable, const string &mainfield,const string &relfield);
	
public:
	unordered_map<string,MainRelField> mRelField; //rel_table --> (main_field,rel_field) //关联表与主表关联关系
};


using PtrMDCR = std::shared_ptr<MainDataConfigRel>;

class DataCache  
{  
public:  
    DataCache() = default; 
    ~DataCache();

	bool Init();
	void Destory();

	//权限相关
	bool authByOrganId(long organId);
	bool authByCommunityId(long communityId);
	bool authByOpts(const std::string &dataarea, const std::string &basecode, long organId, long communityId);
	bool getSysCodesByAreaCode(const std::string &dataarea,long organId,long communityId, std::set<std::string> &syscodeList,bool bMDCA = false);
	bool getSysCodesByAreaCode(const std::string &dataarea, const std::vector<long> &organIds,const std::vector<long> &communityIds, std::set<std::string> &syscodeList);
	bool getChildIdList(long id,int idType,vector<long>& idList);

	//数据分域走配置
	bool CheckConfigArea(const std::string &tableName);
	bool CheckMDCALock(const std::string &areaCode);
	bool CheckMDCANoLock(const std::string &areaCode);
	bool GetAreaCodesByTableName(const std::string &tableName, std::vector<std::string> &areacodeList);
	PtrMDCA GetPtrMDCAByAreaCode(const string &areaCode);
	PtrMDCF GetPtrMDCFByAreaCode(const string &areaCode);
	PtrMDCR GetPtrMDCRByAreaCode(const string &areaCode);
	
	//处理实时数据
	int Deal(string &tablename,::com::alibaba::otter::canal::protocol::Entry &entryMsg);	
	//刷新缓存
	int RefreshAS();
	//加载数据
	int LoadData();
	// EventType->ChangType转换
	void EventTypeToChangType(int nEventtype, string &changeType);
	
private:
	//处理实时数据
	int DealOrgan(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	int DealOrganRel(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	int DealOrganComRel(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	int DealMainDataArea(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	int DealMainDriveSystem(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	int DealMainSubscribe(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	int DealMainDataConfigArea(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	int DealMainDataConfigField(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	int DealMainDataConfigRel(int nEventtype, const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	
	//刷新缓存
	int RefreshOrgan(long organid,string &changeType,bool bUpdate);
	int RefreshOrganComRel(long communityid,long virOrganid,string &changeType,bool bUpdate);
	int RefreshMainDataArea(long areaid,string &changeType,bool bUpdate);
	int RefreshMainDriveSystem(long systemid,string &changeType,bool bUpdate);
	int RefreshMainSubscribe(long subscribeid,string &changeType,bool bUpdate);
	int RefreshMainDataConfigArea(const string &areacode,string &changeType,bool bUpdate);
	int RefreshMainDataConfigField(const string &areacode,string &changeType,bool bUpdate);
	int RefreshMainDataConfigRel(const string &areacode,string &changeType,bool bUpdate);
	
	//加载数据
	int LoadOrgan();
	int LoadOrganComRel();
	int LoadMainDataArea();	
	int LoadMainDriveSystem();	
	int LoadMainSubscribe();
	int LoadMainDataConfigArea();
	int LoadMainDataConfigField();
	int LoadMainDataConfigRel();
	
	//查询数据
	int DcRefreshMs(PtrMainSubscribe ptrms);
	int DcRefreshAreaCode();
	int DcRefreshTableNameAreaCode();
	int DcRefreshFieldRel(const string &areaCode,const PtrMDCA &ptrmdca);
	
	int DcGetOrganCodeByOrganId(long organId,string &organCode,int &status);
	int DcGetOrganIdByCommunityId(long communityId,map<long,int> &organStatus);
	int DcGetAreaCodeByAreaId(long areaId,string &areaCode,int &status);
	int DcGetMainDriveSystemBySystemId(long systemId,MainDriveSystem &mds,int &status);
	int DcGetMainSubscribeBySubscribeId(long subscribeId,PtrMainSubscribe ptrms,int &status);
	int DcGetMainDataConfigAreaByAreaCode(const string &areaCode,PtrMDCA ptrmdca,int &status);
	int DcGetMainDataConfigFieldByAreaCode(const string &areaCode,PtrMDCF ptrmdcf,int &status);
	int DcGetMainDataConfigRelByAreaCode(const string &areaCode,PtrMDCR ptrmdcr,int &status);
	
	void Clear();

	//缓存表基础数据
	unordered_map<long,string> m_organIdToOrganCode;	 		//organ_id --> organ_code	关联表[organ、organ_rel]
	unordered_multimap<long,long> m_communityIdToOrganId;	 	//community_id --> organ_id 关联表[organ_com_rel]	
	unordered_map<long,string> m_areaIdToAreaCode;	 			//area_id --> area_code 关联表[main_data_area]
	unordered_map<long,MainDriveSystem> m_systemIdToMds;		//systemId --> MainDriveSystem 关联表[main_drive_system]
	unordered_map<long,PtrMainSubscribe> m_subscribeIdToMs;		//subscribeId --> PtrMainSubscribe 关联表[main_subscribe]

	//缓存表基础数据 [走配置的数据分域]
	unordered_map<string,PtrMDCA> m_areaCodeToMDCA;			//area_code --> PtrMDCA	关联表[main_data_config_area] 
	unordered_map<string,PtrMDCF> m_areaCodeToMDCF;			//area_code --> PtrMDCF	关联表[main_data_config_field]
	unordered_map<string,PtrMDCR> m_areaCodeToMDCR;			//area_code --> PtrMDCR	关联表[main_data_config_rel]
	
	//经过处理的缓存数据
	unordered_map<string,long> m_areaCodeToAreaId;	 		  //area_code --> area_id
	unordered_map<long,multimap<long,string> > m_organIdToAs; //organid--> [area_id --> syscode]

	//经过处理的缓存数据 [走配置的数据分域]
	unordered_multimap<string,string> m_tableNameToAreaCode;  //tableName --> area_code

	pthread_rwlock_t m_rwlock;		// 读写锁
};  
  
#endif // ___BASE64_H___  

