#ifndef ___C_HANDLER_H___  
#define ___C_HANDLER_H___  

#include <memory>  
#include <vector>
#include <string>
#include <set>
#include <map>
#include <unordered_map>
#include "EntryProtocol.pb.h"
#include "document.h"
#include "datacache.h"

using namespace std;

class SendMsgToMq;

class Handler
{
public:
	Handler() = default;
	~Handler();

	int Init(const string &tablename,SendMsgToMq *sendHandler);

	//定向推送所有数据
	int PushAll(const string& sysCode,const string& areaCode,long organId);

	//处理实时数据
	int Deal(::com::alibaba::otter::canal::protocol::Entry &entryMsg);
	
private:
	//入参合法性调用方校验
	int CreateSql(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,long lId);
	//处理定向推送行数据 入参合法性调用方校验
	int DealPushRow(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,const string &areaCode,const string &syscode,const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	//解析定向推送行数据
	int ParsePushRow(const ::com::alibaba::otter::canal::protocol::RowData& rowData);

	//解析单行数据
	int ParseRow(const ::com::alibaba::otter::canal::protocol::RowData& rowData);
	//处理单个域数据 入参合法性调用方或者上层校验
	int DealAreaCode(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,const string &areaCode,const string &syscode);

	//组包
	string PackMessage(const string &areaCode,const string &baseCode,const string &changeType,PtrMDCA &ptrmdca,rapidjson::Document::AllocatorType& allocator, rapidjson::Value &jsRow);	
	//组JSON串 入参合法性调用方校验
	int PackMessageRowData(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,const string &areaCode,rapidjson::Document::AllocatorType& allocator, rapidjson::Value &jsRow);
	//关联表字段组JSON串 入参合法性调用方校验
	int PackMessageRelTable(PtrMDCA &ptrmdca,PtrMDCF &ptrmdcf,const string &areaCode,const string &relTable,rapidjson::Document::AllocatorType& allocator, rapidjson::Value &jsRow);
	
	//发送数据
	int SendMessage(const string& strBaseCode, const string& strDataArea, long msgOrganId, const string& strJsonMsg);
	
private:
	string m_tablename; //主表名
	int m_nEventtype;	//新增、修改、删除
	
	unordered_map<string,string> m_mfieldValue;		//主表字段 --> 字段值
	set<string>					 m_fieldset;		//主表有变更的字段集合
	string						 m_keyPushName;		//主表主键字段推送名称
	
	string						 m_pushSql;			//定向推送读取数据sql
	vector<string>				 m_fieldvec;		//定向推送取字段值顺序
	
	SendMsgToMq *m_sendHandler;
};

using PtrHandler = std::shared_ptr<Handler>;

#endif // ___BASE64_H___  

