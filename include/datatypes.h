/********************************************
 **  模块名称：datatypes.h
 **  模块功能: 项目公用宏定义
 **  模块简述: 包括常量宏、表字段结构等
 **  编 写 人: lzw978
 **  日    期: 2017.07.25
 **  修 改 人:
 **  修改日期:
 **  修改目的：
 **  特别说明:
 **  问    题：
 *********************************************/

#ifndef __DATA_TYPES_H__
#define __DATA_TYPES_H__

#include <string>
#include <vector>
#include <map>
#include <unordered_map>

using namespace std;



// 数据库编号
enum dbids { DB_NUM0 = 0, DB_NUM1 = 1, DB_VISIT, DB_NUM2 };

// 消息队列topic前缀
#define TOPIC_FRONT       "SEGI_CMHK_MSGCENTER_"

// 表单条数据存储结构
typedef unordered_map<string, string> ColumnData;

// 表明细数据列表数据结构
typedef vector<unordered_map<string, string> > TableData;


#define SUBSCRIBE_DATA_CACHE	1	//采用新的订阅信息缓存方案

// 操作类型
#define CHANGE_TYPE_ADD    "1"  // 新增
#define CHANGE_TYPE_UPD    "2"  // 更新
#define CHANGE_TYPE_DEL    "3"  // 删除

// ----表名宏 begin----
#define TABLE_MAIN_DATA_CONFIG_AREA	   "main_data_config_area"			   // 主数据订阅配置数据分域表
#define TABLE_MAIN_DATA_CONFIG_FIELD   "main_data_config_field"			   // 主数据订阅配置字段表
#define TABLE_MAIN_DATA_CONFIG_REL	   "main_data_config_rel"			   // 主数据订阅配置数据关联表
#define TABLE_ORGAN_REL				   "organ_rel"					   	   // organ_rel表
#define TABLE_MAIN_DATA_AREA		   "main_data_area"					   // 数据分域
#define TABLE_MAIN_SUBSCRIBE           "main_subscribe"                    // 订阅权限表
#define TABLE_MAIN_DRIVE_SYSTEM        "main_drive_system"				   // 主数据第三方系统接入表
#define TABLE_ORGAN                    "organ"                             // 组织机构表
#define TABLE_COMMUNITY                "tb_uhome_community"                // 项目信息表
#define TABLE_POSITION                 "tb_uhome_community_position"       // 项目位置表
#define TABLE_AREA                     "tb_uhome_area"                     // 项目区域表
#define TABLE_BUILD                    "tb_uhome_build"                    // 楼栋信息表
#define TABLE_UNIT                     "tb_uhome_build_unit"               // 单元信息表
#define TABLE_HOUSE                    "tb_uhome_house"                    // 房屋信息表
#define TABLE_USER                     "tb_uhome_admin_user"               // 员工信息表
#define TABLE_CUSTOMER                 "customer"                          // 客户信息表
#define TABLE_RELATION                 "cust_house_rel"                    // 客户与房屋关系表
#define TABLE_CARPARK                  "tb_uhome_parking_place"            // 车场信息表
#define TABLE_EQUIPMENT                "tb_uhome_equipment_info"           // 设备设施表
#define TABLE_ORGCOMREL                "organ_com_rel"                     // 项目和组织机构关系表
#define TABLE_CUSTAREA                 "organ_area_rel"                    // 自定义区域表
#define TABLE_CARPLACE                 "tb_uhome_parking"                  // 车位信息表
#define TABLE_CUSTCAR_REL              "cust_house_parking_rel"            // 客户房屋车位关系表
#define TABLE_JOBTITLE                 "org_jobtitle_rel"                  // 职位表
#define TABLE_APPUSER                  "XXXXXX"                            // 用户表
#define TABLE_PARKING_EQUIP            "parking_equipment"                 // 道闸信息
#define TABLE_PARKING_EQUIP_AUTH       "parking_equip_auth"                // 道闸与月卡授权
#define TABLE_PARKING_CARD_REL         "bill_owner_parking_card_rel"       // 业主停车卡关系
#define TABLE_PARKING_CARD_DEF         "bill_parking_card_def"             // 月卡定义信息
#define TABLE_EQUIP_TYPE               "tb_uhome_equipment"                // 设备类型信息
#define TABLE_EQUIP_ATTR               "tb_uhome_equipment_attr"           // 设备属性
#define TABLE_EQUIP_ATTR_VAL           "tb_uhome_equipment_attr_val"       // 设备属性值
#define TABLE_EQUIP_INST               "tb_uhome_equipment_inst"           // 设备实例信息
#define TABLE_EQUIP_INST_ATTR          "tb_uhome_equipment_inst_attr"      // 设备实例属性
#define TABLE_EQUIP_INST_REL           "equipment_inst_rel"                // 设备实例关系信息
#define TABLE_DOOR                     "tb_uhome_door"                     // 门禁
#define TABLE_DOOR_AUTH                "tb_uhome_user_access"              // 门禁授权
#define TABLE_USERAREA_REL             "tb_uhome_user_area_rel"            // 管家与区域关系
#define TABLE_CAR_INF                  "tb_uhome_car_info"                 // 车辆信息
#define TABLE_CUST_LIFT_REL            "XXXXXX"                            // 客户与电梯门禁关系
#define TABLE_EMP_LIFT_REL             "XXXXXX"                            // 员工与电梯关系
#define TABLE_EMP_DOOR_REL             "XXXXXX"                            // 员工与门禁关系
#define TABLE_PLACE_AREA               "tb_uhome_place_area"               // 停车场区域表
#define TABLE_PRAKING_LANE             "parking_lane"                      // 车道
#define TABLE_PARKING_DOOR             "parking_door"                      // 出入口
#define TABLE_EQUIP_ATTR_VAL_REL       "tb_uhome_equipment_attr_val_rel"   // 设备属性与属性值关系表
#define TABLE_EQUIP_ATTR_REL           "tb_uhome_equipment_attr_rel"       // 设备与属性关系表
#define TABLE_PARKING_CARD             "bill_parking_card"                 // 停车卡信息表
#define TABLE_PARKING_CARD_TYPE_AUTH   "parking_card_type_auth"            // 卡类型授权表
#define TABLE_PARKING_SENTRY           "parking_sentry"                    // 岗亭表
#define TABLE_EQUIP_TEMPLATE_ATTR      "equipment_dt_template_detail_attr" // 设备数据采集明细属性
#define TABLE_EQUIP_THRESHOLD_ATTR     "equipment_threshold_attr"          // 设备阀值采集明细属性
#define TABLE_CARD_TYPE_PARKING_REL    "parking_card_type_parking_rel"     // 月卡类型车位关系表
#define TABLE_FLOOR    				   "tb_uhome_floor"     			   // 楼层表
#define TABLE_RES_LEASE	 			   "res_lease"     			   		   // 租赁逻辑资源表
#define TABLE_ACCT_ITEM_TYPE           "tb_uhome_acct_item_type"           // 账目类型表
#define TABLE_FEE_GROUP_TYPE           "tb_uhome_fee_group_type"           // 费用科目组表
#define TABLE_FEE_ITEM_TYPE            "tb_uhome_fee_item_type"            // 费用科目表
#define TABLE_BILL_ACCT_FEE_ITEM       "bill_acct_fee_item"                // 账目类型与费用科目关系表
#define TABLE_REGION                   "tb_uhome_region"                   // 省市区字典表
#define TABLE_PERSON_BLACK_WHITE       "person_black_white"                // 黑白名单
#define TABLE_BLANK					   "tb_uhome_blank"					   //土地
#define TABLE_PUBAREA				   "tb_uhome_pubarea"				   //公共区域
#define TABLE_FIELD					   "tb_uhome_field"					   //场地资源
#define TABLE_BILLBOARD				   "tb_uhome_billboard"                //广告位资源
#define TABLE_DOOR_ADMINUSER_ACCESS	    "door_adminuser_access"			   // 员工门禁授权表
#define TABLE_DOOR_USER_ACCESS_FULL	    "door_user_access_full"			   // 客户门禁授权全量表
#define TABLE_CUST_VISIT_LOG			"cust_visit_log"				   //访客与门禁关系
#define TABLE_POST					"tb_uhome_post"						//岗位信息
#define TABLE_USER_POST_REL			"user_post_rel"						//人员与岗位关系
#define TABLE_EQUIPMENT_ATTR_ORGAN_REL	"equipment_attr_organ_rel"		//设备属性与组织机构关系表
#define TABLE_EQUIPMENT_ORGAN_REL		"equipment_organ_rel"			//设备类型与组织机构关系

// ----表名宏 end----

// ----表主键 begin----
#define KEY_ORGAN                    "organId"                   // 组织机构标识
#define KEY_COMMUNITY                "organId"                   // 小区标识
#define KEY_POSITION                 "positionId"                // 位置标识
#define KEY_AREA                     "areaId"                    // 区域标识
#define KEY_BUILD                    "buildId"                   // 房屋楼栋标识
#define KEY_UNIT                     "unitId"                    // 单元标识
#define KEY_HOUSE                    "houseId"                   // 房屋标识
#define KEY_USER                     "userId"                    // 用户标识
#define KEY_CUSTOMER                 "custId"                    // 客户标识
#define KEY_RELATION                 "custHouseRelId"            // 客户与房屋关系标识
#define KEY_CARPARK                  "carParkingId"              // 车场标识
#define KEY_EQUIPMENT                "equid"                     // 设备标识
#define KEY_CUSTAREA                 "customAreaId"              // 自定义区域ID
#define KEY_CARPLACE                 "parkingId"                 // 车位ID
#define KEY_CUSTCAR_REL              "custParkingRelId"          // 客户房屋车位关系ID
#define KEY_JOBTITLE                 "jobId"                     // 职位ID
#define KEY_APPUSER                  "XXXXXX"                    // 用户ID todo
#define KEY_PARKING_EQUIP            "parkingEquipId"            // 车场设备ID
#define KEY_PARKING_EQUIP_AUTH       "equipAuthId"               // 授权ID
#define KEY_PARKING_CARD_REL         "relId"                     // 关系ID
#define KEY_PARKING_CARD_DEF         "cardTypeId"                // 卡定义ID
#define KEY_EQUIP_TYPE               "equipmentId"               // 设备类型ID
#define KEY_EQUIP_ATTR               "equipmentAttrId"           // 设备属性ID
#define KEY_EQUIP_ATTR_VAL           "equipmentAttrValId"        // 设备属性值ID
#define KEY_EQUIP_INST               "equipmentInstId"           // 设备实例ID
#define KEY_EQUIP_INST_ATTR          "equipmentInstAttrId"       // 设备实例属性ID
#define KEY_EQUIP_INST_REL           "equipmentInstRelId"        // 设备实例关系ID
#define KEY_DOOR                     "doorId"                    // 门禁ID
#define KEY_DOOR_AUTH                "accessId"                  // 门禁授权id
#define KEY_USERAREA_REL             "relId"                     // 关系ID
#define KEY_CAR_INF                  "carId"                     // 车辆ID
#define KEY_CUST_LIFT_REL            "XXXXXX"                    // todo
#define KEY_EMP_LIFT_REL             "XXXXXX"                    // todo
#define KEY_EMP_DOOR_REL             "XXXXXX"                    // todo
#define KEY_PLACE_AREA               "parkingAreaId"             // 车场区域id
#define KEY_PARKING_LANE             "laneId"                    // 车道id
#define KEY_PARKING_DOOR             "doorId"                    // 出入口id
#define KEY_EQUIP_ATTR_VAL_REL       "equipmentAttrValRelId"     // 设备属性与属性值关系id
#define KEY_EQUIP_ATTR_REL           "equipmentAttrValRelId"     // 设备与属性关系id
#define KEY_PARKING_CARD             "cardId"                    // 卡id
#define KEY_PARKING_CARD_TYPE_AUTH   "cardTypeAuthId"            // 主键
#define KEY_PARKING_SENTRY           "sentryId"                  // 岗亭ID
#define KEY_EQUIP_TEMPLATE_ATTR      "dtTemplateDetailAttrId"    // 主键
#define KEY_EQUIP_THRESHOLD_ATTR     "thresholdlAttrId"          // 主键
#define KEY_CARD_TYPE_PARKING_REL    "relId"                     // 关系ID
#define KEY_FLOOR					 "floorId"					 // 楼层ID
#define KEY_RES_LEASE				 "resId"					 // 空间资源ID
#define KEY_ACCT_ITEM_TYPE           "acctItemTypeId"            // 账目类型id
#define KEY_FEE_GROUP_TYPE           "feeGroupTypeId"            // 费用科目组id
#define KEY_FEE_ITEM_TYPE            "feeItemTypeId"             // 费用科目id
#define KEY_BILL_ACCT_FEE_ITEM       "seqId"                     // 账目类型与费用科目关系id
#define KEY_REGION                   "regionId"                  // 省市区标识id
#define KEY_PERSON_BLACK_WHITE       "personBlackWhiteId"        // 黑白名单id
#define KEY_BLANK					 "blankId"					 // 土地id
#define KEY_PUBAREA					 "pubAreaId"				 // 公共区域id
#define KEY_FIELD					 "fieldId"					 // 场地资源id
#define KEY_BILLBOARD				 "billboardId"        		 // 广告位资源id
#define KEY_DOOR_ADMINUSER_ACCESS	 "accessId"					 // 员工授权 授权标识
#define KEY_DOOR_USER_ACCESS_FULL	 "accessId"					 // 客户门禁授权全量 授权标识
#define KEY_CUST_VISIT_LOG		 "cust_visit_id"			 // 访问信息ID
#define KEY_POST					"postId"        		 // 岗位Id
#define KEY_USER_POST_REL			"relId"        		 	 // 人员与岗位关系id
#define KEY_EQUIPMENT_ATTR_ORGAN_REL	"equipmentAttrOrganRelId" //主键id
#define KEY_EQUIPMENT_ORGAN_REL			"equipmentOrganRelId" 	  //主键id



// ----表主键 end----


// ----数据分类编码 begin----
#define DATA_AREA_ORGAN                     "10" // 组织机构
#define DATA_AREA_COMMUNITY                 "11" // 项目信息
#define DATA_AREA_POSITION                  "12" // 项目位置
#define DATA_AREA_AREA                      "13" // 项目区域
#define DATA_AREA_BUILD                     "14" // 楼栋信息
#define DATA_AREA_UNIT                      "15" // 单元信息
#define DATA_AREA_HOUSE                     "16" // 房屋信息
#define DATA_AREA_USER                      "17" // 员工信息
#define DATA_AREA_CUST                      "18" // 客户信息
#define DATA_AREA_REL                       "19" // 客户与房屋关系
#define DATA_AREA_CAR                       "20" // 车场信息
#define DATA_AREA_EQUIP                     "21" // 设备设施信息
#define DATA_AREA_CUSTAREA                  "22" // 自定义区域
#define DATA_AREA_CARPLACE                  "23" // 车位信息
#define DATA_AREA_CUSTCAR_REL               "24" // 客户房屋车位关系
#define DATA_AREA_JOBTITLE                  "25" // 职位信息表
#define DATA_AREA_APPUSER                   "26" // 用户信息
#define DATA_AREA_PARKING_EQUIP             "27" // 道闸信息
#define DATA_AREA_PARKING_EQUIP_AUTH        "28" // 道闸与月卡授权
#define DATA_AREA_PARKING_CARD_REL          "29" // 业主停车卡关系
#define DATA_AREA_PARKING_CARD_DEF          "30" // 月卡定义信息
#define DATA_AREA_EQUIP_TYPE                "31" // 设备类型信息
#define DATA_AREA_EQUIP_ATTR                "32" // 设备属性
#define DATA_AREA_EQUIP_ATTR_VAL            "33" // 设备属性值
#define DATA_AREA_EQUIP_INST                "34" // 设备实例信息
#define DATA_AREA_EQUIP_INST_ATTR           "35" // 设备实例属性
#define DATA_AREA_EQUIP_INST_REL            "36" // 设备实例关系信息
#define DATA_AREA_DOOR                      "37" // 门禁
#define DATA_AREA_DOOR_AUTH                 "38" // 门禁授权
#define DATA_AREA_USERAREA_REL              "39" // 管家与区域关系
#define DATA_AREA_CAR_INF                   "40" // 车辆信息
#define DATA_AREA_CUST_LIFT_REL             "41" // 客户与电梯门禁关系
#define DATA_AREA_EMP_LIFT_REL              "42" // 员工与电梯关系
#define DATA_AREA_EMP_DOOR_REL              "43" // 员工与门禁关系
#define DATA_AREA_PLACE_AREA                "44" // 车场区域
#define DATA_AREA_PARKING_LANE              "45" // 车道
#define DATA_AREA_PARKING_DOOR              "46" // 出入口
#define DATA_AREA_EQUIP_ATTR_VAL_REL        "47" // 设备属性与属性值关系表
#define DATA_AREA_EQUIP_ATTR_REL            "48" // 设备与属性关系表
#define DATA_AREA_PARKING_CARD              "49" // 停车卡
#define DATA_AREA_PARKING_CARD_TYPE_AUTH    "50" // 卡类型授权信息
#define DATA_AREA_PARKING_SENTRY            "51" // 岗亭信息
#define DATA_AREA_EQUIP_TEMPLATE_ATTR       "52" // 设备数据采集明细属性
#define DATA_AREA_EQUIP_THRESHOLD_ATTR      "53" // 设备阀值明细采集属性
#define DATA_AREA_CARD_TYPE_PARKING_REL     "54" // 月卡类型车位关系表
#define DATA_AREA_FLOOR     				"55" // 楼层表
#define DATA_AREA_RES_LEASE     			"56" // 租赁逻辑资源表
#define DATA_AREA_ACCT_ITEM_TYPE     		"60" // 账目类型表
#define DATA_AREA_FEE_GROUP_TYPE     		"61" // 费用科目组表
#define DATA_AREA_FEE_ITEM_TYPE     		"62" // 费用科目表
#define DATA_AREA_BILL_ACCT_FEE_ITEM     	"63" // 账目类型与费用科目关系表
#define DATA_AREA_REGION     	            "64" // 省市区字典表
#define DATA_AREA_PERSON_BLACK_WHITE     	"65" // 黑白名单
#define DATA_AREA_BLANK						"66" // 土地
#define DATA_AREA_PUBAREA					"67" // 公共区域
#define DATA_AREA_FIELD						"68" // 场地资源
#define DATA_AREA_BILLBOARD					"69" // 广告位资源
#define DATA_AREA_DOOR_ADMINUSER_ACCESS		"MenJin70"	// 员工门禁授权
#define DATA_AREA_DOOR_USER_ACCESS_FULL		"MenJin71"	// 客户门禁授权全量表
#define DATA_AREA_CUST_VISIT_LOG			"MenJin72"	// 访客与门禁关系
#define DATA_AREA_POST						"POST73"	// 岗位信息
#define DATA_AREA_USER_POST_REL				"POST74"	// 人员与岗位关系
#define DATA_AREA_EQUIPMENT_ATTR_ORGAN_REL	"75"	// 设备属性与组织机构关系表
#define DATA_AREA_EQUIPMENT_ORGAN_REL		"76"	// 设备类型与组织机构关系


// ----数据分类编码 end----



// ----指令宏定义begin-----
// 组织机构表
#define ORGAN_ADD                    1
#define ORGAN_UPD                    2
#define ORGAN_DEL                    3
// 项目信息表
#define COMMUNITY_ADD                4
#define COMMUNITY_UPD                5
#define COMMUNITY_DEL                6
// 项目位置表
#define POSITION_ADD                 7
#define POSITION_UPD                 8
#define POSTTION_DEL                 9
// 项目区域表
#define AREA_ADD                     10
#define AREA_UPD                     11
#define AREA_DEL                     12
// 楼栋信息表
#define BUILD_ADD                    13
#define BUILD_UPD                    14
#define BUILD_DEL                    15
// 单元信息表
#define UNIT_ADD                     16
#define UNIT_UPD                     17
#define UNIT_DEL                     18
// 房屋信息表
#define HOUSE_ADD                    19
#define HOUSE_UPD                    20
#define HOUSE_DEL                    21
// 员工信息表
#define USER_ADD                     22
#define USER_UPD                     23
#define USER_DEL                     24
// 客户信息表
#define CUSTOMER_ADD                 25
#define CUSTOMER_UPD                 26
#define CUSTOMER_DEL                 27
// 客户房屋关系表
#define RELATION_ADD                 28
#define RELATION_UPD                 29
#define RELATION_DEL                 30
// 车场信息
#define CARPARK_ADD                  31
#define CARPARK_UPD                  32
#define CARPARK_DEL                  33
// 设备设施信息
#define EQUIP_ADD                    34
#define EQUIP_UPD                    35
#define EQUIP_DEL                    36
// 项目和组织机构关系
#define ORGCOM_REL_ADD               37
#define ORGCOM_REL_UPD               38
#define ORGCOM_REL_DEL               39
// 自定义区域信息
#define CUSTAREA_ADD                 40
#define CUSTAREA_UPD                 41
#define CUSTAREA_DEL                 42
// 车位信息
#define CARPLACE_ADD                 43
#define CARPLACE_UPD                 44
#define CARPLACE_DEL                 45
// 客户房屋车位关系
#define CUSTCAR_REL_ADD              46
#define CUSTCAR_REL_UPD              47
#define CUSTCAR_REL_DEL              48
// 职位信息表
#define JOBTITLE_ADD                 49
#define JOBTITLE_UPD                 50
#define JOBTITLE_DEL                 51
// 用户信息
#define APPUSER_ADD                  52
#define APPUSER_UPD                  53
#define APPUSER_DEL                  54
// 道闸信息
#define PARKING_EQUIP_ADD            55
#define PARKING_EQUIP_UPD            56
#define PARKING_EQUIP_DEL            57
// 道闸与月卡授权
#define PARKING_EQUIP_AUTH_ADD       58
#define PARKING_EQUIP_AUTH_UPD       59
#define PARKING_EQUIP_AUTH_DEL       60
// 业主停车卡关系
#define PARKING_CARD_REL_ADD         61
#define PARKING_CARD_REL_UPD         62
#define PARKING_CARD_REL_DEL         63
// 月卡定义信息
#define PARKING_CARD_DEF_ADD         64
#define PARKING_CARD_DEF_UPD         65
#define PARKING_CARD_DEF_DEL         66
// 设备类型信息
#define EQUIP_TYPE_ADD               67
#define EQUIP_TYPE_UPD               68
#define EQUIP_TYPE_DEL               69
// 设备属性
#define EQUIP_ATTR_ADD               70
#define EQUIP_ATTR_UPD               71
#define EQUIP_ATTR_DEL               72
// 设备属性值
#define EQUIP_ATTR_VAL_ADD           73
#define EQUIP_ATTR_VAL_UPD           74
#define EQUIP_ATTR_VAL_DEL           75
// 设备实例信息
#define EQUIP_INST_ADD               76
#define EQUIP_INST_UPD               77
#define EQUIP_INST_DEL               78
// 设备实例属性
#define EQUIP_INST_ATTR_ADD          79
#define EQUIP_INST_ATTR_UPD          80
#define EQUIP_INST_ATTR_DEL          81
// 设备实例关系信息
#define EQUIP_INST_REL_ADD           82
#define EQUIP_INST_REL_UPD           83
#define EQUIP_INST_REL_DEL           84
// 门禁
#define DOOR_ADD                     85
#define DOOR_UPD                     86
#define DOOR_DEL                     87
// 门禁授权
#define DOOR_AUTH_ADD                88
#define DOOR_AUTH_UPD                89
#define DOOR_AUTH_DEL                90
// 管家与区域关系
#define USERAREA_REL_ADD             91
#define USERAREA_REL_UPD             92
#define USERAREA_REL_DEL             93
// 车辆信息
#define CAR_INF_ADD                  94
#define CAR_INF_UPD                  95
#define CAR_INF_DEL                  96
// 客户与电梯门禁关系
#define CUST_LIFT_REL_ADD            97
#define CUST_LIFT_REL_UPD            98
#define CUST_LIFT_REL_DEL            99
// 员工与电梯关系
#define EMP_LIFT_REL_ADD             100
#define EMP_LIFT_REL_UPD             101
#define EMP_LIFT_REL_DEL             102
// 员工与门禁关系
#define EMP_DOOR_REL_ADD             103
#define EMP_DOOR_REL_UPD             104
#define EMP_DOOR_REL_DEL             105
// 车场区域
#define PLACE_AREA_ADD               106
#define PLACE_AREA_UPD               107
#define PLACE_AREA_DEL               108
// 车道
#define PARKING_LANE_ADD             109
#define PARKING_LANE_UPD             110
#define PARKING_LANE_DEL             111
// 出入口
#define PARKING_DOOR_ADD             112
#define PARKING_DOOR_UPD             113
#define PARKING_DOOR_DEL             114
// 设备属性与属性值关系表
#define EQUIP_ATTR_VAL_REL_ADD       115
#define EQUIP_ATTR_VAL_REL_UPD       116
#define EQUIP_ATTR_VAL_REL_DEL       117
// 设备与属性关系表
#define EQUIP_ATTR_REL_ADD           118
#define EQUIP_ATTR_REL_UPD           119
#define EQUIP_ATTR_REL_DEL           120
// 停车卡
#define PARKING_CARD_ADD             121
#define PARKING_CARD_UPD             122
#define PARKING_CARD_DEL             123
// 卡类型授权信息
#define PARKING_CARD_TYPE_AUTH_ADD   124
#define PARKING_CARD_TYPE_AUTH_UPD   125
#define PARKING_CARD_TYPE_AUTH_DEL   126
// 岗亭信息
#define PARKING_SENTRY_ADD           127
#define PARKING_SENTRY_UPD           128
#define PARKING_SENTRY_DEL           129
// 设备数据采集明细属性
#define EQUIP_TEMPLATE_ATTR_ADD      130
#define EQUIP_TEMPLATE_ATTR_UPD      131
#define EQUIP_TEMPLATE_ATTR_DEL      132
// 设备阀值明细采集属性
#define EQUIP_THRESHOLD_ATTR_ADD     133
#define EQUIP_THRESHOLD_ATTR_UPD     134
#define EQUIP_THRESHOLD_ATTR_DEL     135
// 月卡类型车位关系表
#define CARD_TYPE_PARKING_TYPE_ADD     136
#define CARD_TYPE_PARKING_TYPE_UPD     137
#define CARD_TYPE_PARKING_TYPE_DEL     138

// 刷新订阅权限缓存命令
#define FLUSH_SUBSCRIBE_AUTH       139

// 楼层表
#define FLOOR_ADD     140
#define FLOOR_UPD     141
#define FLOOR_DEL     142
// 租赁逻辑资源表
#define RES_LEASE_ADD     143
#define RES_LEASE_UPD     144
#define RES_LEASE_DEL     145

// 项目组织机构关系--新增项目位置
#define ORGCOMREL_ADD_POSITION     146

// 账目类型表
#define ACCT_ITEM_TYPE_ADD     		147
#define ACCT_ITEM_TYPE_UPD     		148
#define ACCT_ITEM_TYPE_DEL     		149

// 费用科目组表
#define FEE_GROUP_TYPE_ADD          150  		 
#define FEE_GROUP_TYPE_UPD          151
#define FEE_GROUP_TYPE_DEL          152

// 费用科目表
#define FEE_ITEM_TYPE_ADD           153
#define FEE_ITEM_TYPE_UPD           154
#define FEE_ITEM_TYPE_DEL           155

// 账目类型与费用科目关系表
#define BILL_ACCT_FEE_ITEM_ADD     	156 
#define BILL_ACCT_FEE_ITEM_UPD      157
#define BILL_ACCT_FEE_ITEM_DEL      158

// 省市区字典表
#define REGION_ADD     	            159 
#define REGION_UPD                  160
#define REGION_DEL                  161

// 黑白名单
#define PERSON_BLACK_WHITE_ADD     	162 
#define PERSON_BLACK_WHITE_UPD      163
#define PERSON_BLACK_WHITE_DEL      164

// 土地
#define BLANK_ADD					165
#define BLANK_UPD					166
#define BLANK_DEL					167

//公共区域
#define PUBAREA_ADD					168
#define PUBAREA_UPD					169
#define PUBAREA_DEL					170

// 场地资源
#define FIELD_ADD					171
#define FIELD_UPD					172
#define FIELD_DEL					173

//广告位资源
#define BILLBOARD_ADD				174
#define BILLBOARD_UPD				175
#define BILLBOARD_DEL				176

// 员工门禁授权
#define DOOR_ADMINUSER_ACCESS_ADD	177
#define DOOR_ADMINUSER_ACCESS_UPD	178
#define DOOR_ADMINUSER_ACCESS_DEL	179

// 客户门禁授权全量
#define DOOR_USER_ACCESS_FULL_ADD	180
#define DOOR_USER_ACCESS_FULL_UPD	181
#define DOOR_USER_ACCESS_FULL_DEL	182

// 访客与门禁关系
#define CUST_VISIT_LOG_ADD	183
#define CUST_VISIT_LOG_UPD	184
#define CUST_VISIT_LOG_DEL	185

// 岗位信息
#define POST_ADD				186
#define POST_UPD				187
#define POST_DEL				188

// 人员与岗位关系
#define USER_POST_REL_ADD		189
#define USER_POST_REL_UPD		190
#define USER_POST_REL_DEL		191

// 设备属性与组织机构关系表
#define EQUIPMENT_ATTR_ORGAN_REL_ADD	192
#define EQUIPMENT_ATTR_ORGAN_REL_UPD	193
#define EQUIPMENT_ATTR_ORGAN_REL_DEL	194

// 设备类型与组织机构关系
#define EQUIPMENT_ORGAN_REL_ADD		195
#define EQUIPMENT_ORGAN_REL_UPD		196
#define EQUIPMENT_ORGAN_REL_DEL		197

// ----指令宏定义end------------

//错误码定义
/*系统错误码*/
#define        SYS_ERR_SUCCESS                  0x0              //执行成功
#define        SYS_ERR_FAILED					0xffffffff		 //执行失败
#define        SYS_ERR_PARA_INVALID             0x1000           //入参不合法
#define        SYS_ERR_MEM_ALLOCATE             0x1001           //内存分配失败
#define        SYS_ERR_UNKNOWN             		0x1002           //未知错误

// 数据查询相关错误码 0x2000~0x2fff
#define        SYS_DB_DISCONNECT                0x2000           //数据库断开连接
#define        SYS_DB_QUERY_FAILED              0x2001           //查询失败
#define        SYS_DB_QUERY_NOTFOUND            0x2002           //未查询到记录
#define        SYS_DB_QUERY_UNKNOWERR           0x2003           //查询未知错误

//业务处理相关 0x3000~0x3fff
#define        SYS_MC_CONSUME_SUCCESS           0x3000           // 消费成功
#define        SYS_MC_SEND_FAILED               0x3001           // MQ发送数据失败
#define        SYS_MC_RECV_FAILED               0x3002           // MQ接收数据失败
#define        SYS_MC_FORMAT_INVALID            0x3003           // 格式非法
#define        SYS_MC_DATA_DROPED               0x3004           // 数据丢弃
#define        SYS_MC_AUTH_FAILED               0x3005           // 订阅鉴权失败
#define        SYS_MC_FLUSH_AUTH_FAILED         0x3006           // 刷新订阅权限失败

// 数据分类编码与系统编码对应关系
typedef multimap<string, string> MapBaseCodeList;
// 获取返回结果集id列表
typedef vector<long> vecIDList;

typedef struct stuDirectPushInfo
{
	long 	subscribeId;		//订阅ID
	long	pushTime;			//请求推送时间
	string	baseCode;			//系统编码
	string 	areaCode;			//数据域分类编码
	long	organId;			//组织机构id
}directPushInfo;

// ----数据库表结构体(注意进行初始化) begin----
// 组织机构表organ
typedef struct stuOrgan
{
    int    organ_id;         // 组织机构标识
    string region_code;      // 区域编码
    string organ_code;       // 组织结构编码
    int    ismultipar;       // 是否有父节点 1-有 0-没有
    string name;             // 公司名称
    string py_name;          // 机构名称拼音简写
    int    status;           // 状态 1-有效 0-无效
    string create_time;      // 创建时间
    int    orgtype;          // 类型：1：物业 2：运营代理商 3:供应商 4:经销商 5:事业部 6:小区 7:部门 8:虚拟小区 9:排班小组 10:专业化公司
    int    is_head_part;     // 是否总部标识
    int    reg_province;     // 注册省
    int    reg_city;         // 注册市
    string update_time;      // 更新时间
    string organ_icon;       // 组织机构图标
    string userdefined_name; // 自定义名称
    int    organ_type;       // 机构大类型
    string e_organ_id;       // 第三方组织机构来源
    string e_source;         // 第三方数据来源
    stuOrgan(): organ_id(0), ismultipar(0), status(0), orgtype(0), is_head_part(0), reg_province(0), reg_city(0), organ_type(0)
    {
    }
} stuOrganTab;

// 组织机构列表
typedef std::vector<stuOrganTab> vecOrganList;


// 项目信息表tb_uhome_community
typedef struct stuCommunity
{
    int    community_id;        // 小区标识
    int    custom_area_id;      // 第三方自定义区域ID
    int    organ_id;            // 组织机构标识
    string name;                // 小区名称
    string py_sname;            // 小区拼音简称
    int    province;            // 所在省
    int    city;                // 所在市
    int    region;              // 所在区
    int    street;              // 街道办
    string address;             // 小区地址
    string description;         // 小区描述
    double longitude;           // 经度
    double latitude;            // 维度
    string charge_person;       // 负责人
    string tel;                 // 联系电话
    string pic1;                // 小区图片一
    string pic2;                // 小区图片二
    string pic3;                // 小区图片三
    string pic4;                // 小区图片四
    string pic5;                // 小区图片五
    int    person;              // 维护人
    int    status;              // 状态:0-无效，1-有效
    string create_time;         // 创建时间
    string update_time;         // 更新时间
    int    sign;                //
    int    is_review_activity;  // 否启用审核发布活动功能,0:表示未启用,1:表示启用
    string community_attrs;     //
    string syn_time;            // 同步时间
    int    auto_pay;            // 小区是否开通自动缴费:1-开通 0-未开通
    string community_type;      // 项目类型:住宅小区、商业写字楼、别墅、综合体、酒店、院校、政府机构
    string build_time;          // 项目成立日期
    string take_over_begin_time;// 物业接管开始日期
    string contract_time;       // 物业合同结束日期
    string mangar_area;         // 物业管理面积
    string build_area;          // 项目总建筑面积
    string total_area;          // 项目总占地面积
    string green_area;          // 项目绿化面积
    string total_house;         // 项目总户数
    string pay_house;           // 项目交付户数
    string check_in_house;      // 项目入住户数
    int    online_flag;         // 小区上线标识 1-全部上线 2-业主上线 3-常服务上线
    string owner_online_date;   // 业主APP上线时间
    string property_online_date;// 常服务上线时间
    string parcel;              // 宗地号
    string use_desc;            // 用途
    int    age_limit;           // 使用年限
    int    source;              // 项目来源，从字典表取
    string dev_name;            // 项目开发商名称
    int    charge_type;         // 收费方式(包干制、酬金制)
    int    busi_type;           // 业务类型（委托管理、顾问管理、单项服务委托）
    int    owners_com_flag;     // 是否成立业委会，1 是 ，0 不是
    int    lift_nums;           // 电梯数量
    int    parking_nums;        // 停车场数量
    string first_join_date;     // 首次入伙时间
    string thirdCommunityId;    // 第三方项目Id
	string code;				// 项目CODE

    stuCommunity(): community_id(0), custom_area_id(0),organ_id(0), province(0), city(0), region(0),
    street(0), longitude(0.0), latitude(0.0), person(0), status(0),
    sign(0), is_review_activity(0), auto_pay(0), online_flag(0),
    age_limit(0), source(0), charge_type(0), busi_type(0),
    owners_com_flag(0), lift_nums(0), parking_nums(0)
    {}
} stuTbUhomeCommunityTab;

// 项目信息列表
typedef std::vector<stuTbUhomeCommunityTab> vecTbUhomeCommList;



// 项目位置表 tb_uhome_community_position
typedef struct stuPosition
{
    int     position_id;                // 位置标识，序列，不重复
    int     up_position_id;             // 父位置ID，用于楼栋和停车场，比如位置为单元时，此去填单元对应的楼栋位置信息
	int     community_id;               // 小区标识
    string  position_name;              // 位置名称
    string  description;                // 描述
    int     position_type;              // 位置类型，1：建筑类，2：公共区域，3：停车场
    int     sub_position_type;          // 当位置类型为1时，0：表示楼栋，1：表示单元，2：表示楼层 当位置类型为2时，固定值，填0，表示公共区域 当位置类型为3时，0：表示车场，1：表示车场区域
    string  position_picture_path;      // 存放位置对应图片的路径
    string  longitude;                  // 存放位置经度，以后扩展用
    string  latitude;                   // 存放位置纬度，以后扩展用（比如巡更路线实时跟踪）
    int     state;                      // 状态: 1：有效；0：无效，默认填1
	string	objId;						// 关联楼栋、单元、楼层、车场、车场区域ID
    string  create_date;                // 创建时间
    string  modify_date;                // 修改时间
    int     operation_staff;            // 操作员工ID
    int     classification_id;          //
	stuPosition(): position_id(0), up_position_id(0),community_id(0),
    position_type(0), sub_position_type(0), state(0), operation_staff(0), classification_id(0)
    {}
} stuTbUhomeCommunityPositionTab;

// 项目位置列表
typedef std::vector<stuTbUhomeCommunityPositionTab> vecTbUhomeCommPosiList;



// 项目区域表 tb_uhome_area
typedef struct stuArea
{
    int     area_id;       // 区域标识
    int     community_id;  // 小区标识
    string  name;          // 区域名称
    string  description;   // 描述
    int     person;        // 维护人
    int     status;        // 状态:0-无效 1-有效
    string  create_time;   // 创建时间
    string  update_time;   // 更新时间
    string  butler_name;   // 管家名称
    string  butler_tel;    // 管家电话

    stuArea(): area_id(0), community_id(0), person(0), status(0)
    {}
} stuTbUhomeAreaTab;

// 项目区域列表
typedef std::vector<stuTbUhomeAreaTab> vecTbUhomeAreaList;



// 楼栋信息 tb_uhome_build
typedef struct stuBuild
{
    int     build_id;         // 房屋楼栋标识
    int     community_id;     // 小区标识
    int     area_id;          // 区域标识
    string  name;             // 房屋楼栋名称
    int     build_floor;      // 总楼层
    string  description;      // 描述
    int     person;           // 维护人
    int     status;           // 状态:0-无效，1-有效
    string  create_time;      // 创建时间
    string  update_time;      // 更新时间
    string  syn_time;         // 同步时间
    string  acct_build_name;  // 账单建筑名称
    int     seq;              // 楼栋排序号
    int     charge_type;      // 收费方式(包干制、酬金制)
    int     format_type;      // 业态
    string  code;			  // 楼栋编码
    string  thirdBuildId;     // 第三方楼栋Id
	string	build_house_type; // 房屋业态
   
    stuBuild(): build_id(0), community_id(0), area_id(0), build_floor(0),
    person(0), status(0), seq(0), charge_type(0), format_type(0)
    {}
} stuTbUhomeBuildTab;

// 楼栋信息列表
typedef std::vector<stuTbUhomeBuildTab> vecTbUhomeBuildList;



// 单元信息 tb_uhome_build_unit
typedef struct stuUnit
{
    int     sid;         // 主键标识
    int     build_sid;   // 楼栋主键外键
    string  unit_name;   // 单元名称
    string  syn_time;    // 同步时间
    int     status;      // 状态: 1-有效 0-无效
    string  code;		 // 单元编码
    string  thirdUnitId; // 第三方单元Id
    stuUnit(): sid(0), build_sid(0), status(0)
    {}
} stuTbUhomeBuildUnitTab;

// 单元信息列表
typedef std::vector<stuTbUhomeBuildUnitTab> vecTbUhomeBuildUnitList;



// 房屋信息 tb_uhome_house
typedef struct stuHouse
{
    int     house_id;          // 房屋标识
    int     build_id;          // 房屋楼栋标识
    string  unit;              // 单元
    int     floor;             // 楼层
    int     hall;              // 厅
    int     room;              // 室
    int     toilet;            // 卫
    string  face;              // 朝向
    string  room_no;           // 房号
    double  area;              // 面积
    string  join_mess_time;    // 入伙时间
    string  repair_time;       // 保修时间
    string  description;       // 描述
    int     person;            // 维护人
    int     status;            // 状态0-无效 1-有效
    string  create_time;       // 创建时间
    string  update_time;       // 更新时间
    string  invite_code;       // 邀请码
    int     invite_nums;       // 发送邀请次数
    int     reg_nums;          // 房屋最大能被注册次数 默认5次
    string  syn_time;          // 同步时间
    string  acct_unit_name;    // 账单单元名称
    string  acct_room_no;      // 账单房号
    int     unit_id;           // 单元id
    string  acct_house_code;   // 财务系统房屋编码
    int     sub_house_id;      // 次双拼房id
    int     main_house_id;     // 主双拼房id
    double  bill_area;         // 计费面积
    int     house_type;        // 房屋类型
    int     apartment_id;      // 户型ID(针对于公寓才会填此属性)
    int     bed_count;         // 床位数(针对于宿舍才会填此属性)
    int     house_status;      // 房屋业务状态：未售、已售未入住、入伙、装修、入住
    int     res_type;          // 房源类型：0普通房源，1租赁房源
    int     lease_fee;         // 租金指导价格
    double  house_height;      // 层高
    double  curtain_wall_area; // 幕墙面积
    double  use_area;          // 使用面积
    double  lease_area;        // 出租面积
    int     no_paper_flag;     // 无纸化标志，1已同意
    string  house_name;        // 房屋名称（楼栋+单元+房号）
    int     community_id;      // 小区ID
    string  house_category;    // 房屋业态
    string  status_type;       // 房屋状态类型
    string  complete_date;     // 竣工时间
    string  e_house_id;        // 三方系统房屋id
    string  code;			   // 房屋编码
    string  thirdHouseId;      // 第三方房屋id
    int     resType;           // 资源类型
    double  innerArea;         // 套内面积
    double  shareArea;         // 分摊面积
    double  basementArea;      // 地下室面积
    double  salesArea;         // 销售面积
    double  gardenArea;        // 花园面积
    int     floor_id;          // 楼层id
	int		virtual_flag;		// 是否虚拟房间
	int		purposeType;		// 房屋用途

    stuHouse(): house_id(0), build_id(0), floor(0), hall(0), room(0), toilet(0), area(0.0),
    person(0), status(0), invite_nums(0), reg_nums(0), unit_id(0), sub_house_id(0),
    main_house_id(0), bill_area(0.0), house_type(0), apartment_id(0), bed_count(0),
    house_status(0), res_type(0), lease_fee(0), house_height(0.0), curtain_wall_area(0.0),
    use_area(0.0), lease_area(0.0), no_paper_flag(0), community_id(0),resType(0),
    innerArea(0.0), shareArea(0.0), basementArea(0.0), salesArea(0.0), gardenArea(0.0),floor_id(0)
	,virtual_flag(0), purposeType(0)
    {}
} stuTbUhomeHouseTab;

// 房屋信息列表
typedef std::vector<stuTbUhomeHouseTab> vecTbUhomeHouseList;



// 员工信息 tb_uhome_admin_user
typedef struct stuUser
{
    int     user_id;         // 用户标识
    int     organ_id;        // 组织机构标识, 对于物业员工此标识指的物业公司，对于商户此标识指的商户企业
    string  nickname;        // 用户昵称
    string  ico;             // 头像,存储图片相对路径
    string  pwd;             // 密码
    string  name;            // 姓名
    string  py_name;         // 员工始名拼音简称
    int     sex;             // 性别 1-女，2-男
    string  tel;             // 联系电话
    string  short_tel;       // 短号
    string  qq;              // QQ
    string  email;           // 邮件
    string  identity;        // 身份证
    string  user_desc;       // 描述
    int     type;            // 用户类型: 1:物管用户，4:商户用户,8:平台管理用户
    int     status;          // 状态: 1为正常、2为注销
    string  job_number;      // 工号，此属性针对物业员工
    string  last_login_time; // 最后登录时间
    string  access_token;    // 访问标识, 访问后台时必须认证此标识，每次登录会产生
    string  access_expire;   // 访问协议
    string  create_time;     // 创建时间
    string  update_time;     // 更新时间
    string  ios_token_code;  // 物管登录会上报IOS TOKEN值
    string  syn_time;        // 同步时间
    string  type_code;       // 账号类型,01物业,04经销商,05供应商,0104物业和经销商,0105物业和供应商
    string  icall_number;    // 呼叫中心,话务员工号
    int     is_admin;        // 是否机构管理员 1是，0不是
    string  call_enter_id;   // 对应400企业id
    int     skill_id;        // 技能id
    int     skill_year;      // 从事技术年限
    int     work_year;       // 员工工龄
    int     empiric_num;     // 员工经验值
    int     job_community;   // 工作小区
    string  device_id;       // 员工账号邦定的设备ID
    string  register_id;     // 极光注册ID
    int     driver_flag;     // 驾照标识
    string  birthday;        // 生日
    int     jobid;           // 职位ID
    int     bussness_id;     // 人员关系
    int     census_type;     // 户籍类型(1-农业，2-非农)
    string  address;         // 户籍地址
    string  census_address;  // 住址
    string  degree;          // 学位
    int     edu_id;          // 学历id
    string  skill_ids;       // 技能id拼接
    string  e_job_id;        // 三方系统部门id
    string  e_user_id;       // 三方系统用户id
    int     is_butler;       // 是否管家员工
    int		staff_type;		 // 1:正式员工;2:劳务外包
    string  locationCode;    // 常住地编码
    string  locationAddr;    // 常住地地址
    string	user_level;		 // 职级
    string	position_type;	 // 职级类型
    string	persg;			 // 用工关系
	string	userFace;		//人脸通行证图片地址
	string	user_title;		// 三一职称
	string	key_position;	// 三一关键岗
	string acct_code;		// 员工财务编码
	string acct_belong;		// 员工财务归属
    stuUser(): user_id(0), organ_id(0), sex(0), type(0), status(0), is_admin(0), skill_id(0),
    skill_year(0), work_year(0), empiric_num(0), job_community(0), driver_flag(0),
    jobid(0), bussness_id(0), census_type(0), edu_id(0), is_butler(0), staff_type(0)
    {}
} stTbUhomeAdminUserTab;

// 员工信息列表
typedef std::vector<stTbUhomeAdminUserTab> vecTbUhomeAdminUserList;



// 客户信息 customer
typedef struct stuCustomer
{
    int     cust_id;         // 客户ID
    int     person_id;       // 自然人ID
    int     community_id;    // 小区ID
    string  cust_code;       // 客户编码
    int     user_id;         // 用户标识，当客户注册为优家园用户时，回填该字段
    string  cust_name;       // 用户名称
    string  cust_phone;      // 填手机号码
    string  home_phone;      // 住宅电话
    string  address;         // 联系地址
    int     marital_status;  // 1：已婚，2：未婚，3：离异
    string  native_place;    // 籍贯
    string  households_addr; // 户籍地址
    int     qualification;   // 学历
    string  cur_school;      // 在读院校
    string  gra_school;      // 毕业院校
    string  strong_point;    // 特长
    string  interest;        // 兴趣爱好
    string  food_interest;   // 美食爱好
    string  job;             // 职业
    string  company_name;    // 工作单位
    string  company_addres;  // 工作单位地址
    string  cust_work_phone; // 工作单位联系电话
    string  qq_nbr;          // QQ号码
    string  wx_nbr;          // 微信号码
    string  email;           // 邮箱
    string  contact_name;    // 联系人
    string  contact_phone;   // 联系人电话
    string  crt_time;        // 创建时间
    string  mod_time;        // 修改时间
    int     cust_channel;    // 1：优家园注册；2：物业导入
    int     cust_level;      // 客户等级1-5级
    string  cust_desc;       // 备注
    int     add_user_id;     // 录入员工ID
    int     mod_user_id;     // 修改员工
    string  send_flag;       // 发送标志
    string  taxpayer_id;     // 纳税人识别号
    string  taxpayer_code;   // 纳税人编号
    string  company_id;      // 企业唯一识别号
    string  tax_reg_id;      // 税务登记证号
    string  company_lic;     // 营业执照号
    string  open_time;       // 开业日期
    string  end_time;        // 停业日期
    string  national;        // 国籍
    string  volk;            // 民族
    string  photo_path;      // 照片路径
    int     organ_id;        // 虚拟小区id
    string	cust_source;	 // 客户来源
    int		cust_state;		 // 客户状态
    string  thirdCustId;     // 第三方客户Id
    int     c_id;            // 客户id
    int     sex;             // 性别
    string  certi_nbr;       // 证件号码
    string  cust_pub_type;   // 客户分类
    string  birthday;        // 生日
    int     certi_type;      // 证件类型
	string	face_path;		 // 人脸头像地址
	int strategy_type;	// 战略类型
	int ecology_type;	// 生态类型
	int province;	// 省份
	int city;	// 城市
	int region;	// 区域
	int business_state;	// 企业状态
	string company_type;	// 企业类型
	
    stuCustomer() : cust_id(0), person_id(0), community_id(0), user_id(0), marital_status(0), qualification(0),
    cust_channel(0), cust_level(0), add_user_id(0), mod_user_id(0), organ_id(0), cust_state(0), sex(0), certi_type(0)
	, strategy_type(0), ecology_type(0), province(0), city(0), region(0), business_state(0)
    {}
} stuCustomerTab;

// 客户信息列表
typedef std::vector<stuCustomerTab> vecCustomerList;

// 企业客户扩展信息 cust_ext
typedef struct stuCustExt
{
    string  industry;        // 所属行业
    string  creditCode;      // 统一社会信用代码
    string  registeredAddr;  // 注册地址
    string  establishDate;   // 成立日期
      
}stuCustExtTab;

// 企业客户扩展信息列表
typedef std::vector<stuCustExtTab> vecCustExtList;

// 客户与房屋信息 cust_house_rel
typedef struct stuCustHouseRel
{
    int     cust_house_rel_id;  // 主键ID
    int     cust_id;            // 客户ID
    int     cust_type;          // 客户类型(业主，租客，成员，访客)
    int     rel_type;           // 0为小区，1为房屋
    int     obj_id;             // 小区ID/房屋ID
    string  join_time;          // 入伙时间
    string  in_time;            // 入住时间
    string  out_time;           // 离开时间
    int     cust_status;        // 客户住房状态(1000在住，1001不住，1003注销)
    int     up_cust_id;         // 上级客户ID
    int     cust_rel_type;      // 上级客户关系
    string  eff_time;           // 租赁起始时间
    string  exp_time;           // 租赁结束时间
    string  decorate_time;      // 最新装修时间
    int     community_id;       // 小区ID
    int     jf_flag;            // 计费表示1表示有效0表示无效
    int     add_user_id;        // 操作员id
    string  crt_time;           // 创建时间
    int     mod_user_id;        // 修改用户id
    string  mod_time;           // 修改时间
    int     apartment_house_id; // 户型ID(针对于公寓才会填此属性)
    string  main_flag;          // 主业主标示1为主业主
    string  black_list_flag;    // 黑名单标示
    string  black_list_reason;  // 黑名单原因
    int     black_list_user_id; // 加入黑名单员工
    string  black_list_date;    // 加入黑名单时间
    int     organ_id;           // 虚拟小区id
	string	resource_name;		// 资源名称(对象名称)
	int		build_id;			// 楼栋
	int		unit_id;			// 单元
    stuCustHouseRel(): cust_house_rel_id(0), cust_id(0), cust_type(0), rel_type(0), obj_id(0),
    cust_status(0), up_cust_id(0), cust_rel_type(0), community_id(0),
    jf_flag(0), add_user_id(0), mod_user_id(0), apartment_house_id(0),
	black_list_user_id(0), organ_id(0), build_id(0), unit_id(0)
    {}
} stuCustHouseRelTab;

// 客户与房屋关系列表
typedef std::vector<stuCustHouseRelTab> vecCustHouseList;



// 车场信息: tb_uhome_parking_place
typedef struct stuParkingPlaceInfo
{
    int    place_id;              // 车场id
    int    community_id;          // 组织机构id
    string place_code;            // 车场编码
    int    type_id;               // 对应计费资源
    string description;           // 描述
    string place_name;            // 车场名称
    string update_time;           // 更新时间
    int    place_nums;            // 车位数量
    double place_area;            // 车场面积
    string place_addr;            // 车场地址
    double place_longitude;       // 经度
    double place_latitude;        // 纬度
    int    status;                // 状态(1-启用 0-禁用)
    string create_time;           // 创建时间
    int    parking_flag;          // 停车标识 0：不允许停 1:允许停
    int    out_parking_flag;      // 非小区车辆停车标识 0：不允许停 1:允许停
    int    permit_cards;          // 允许办卡数
    int    acct_item_type_id;     // 账目类型id,表示一个账目
    int    fee_item_type_id;      // 费用科目id,表示一类费用
    string parking_private_key;   // 签名key
    int    community_parking_seq; // 项目停车场序列
    int    parking_system_id;     // 停车场设备id
    int    charge_method;         // 充值方式 0：非自然月 1：自然月
    int    expire_gate_value;     // 到期提醒阀值 距离卡失效日期多少天开始提醒.单位：天.默认3天
    int    remind_user_id1;       // 充值提醒人1 充值提醒人1 提醒物业员工手动同步卡信息到第三方系统
    int    remind_user_id2;       // 充值提醒人2 充值提醒人2  提醒物业员工手动同步卡信息到第三方系统
    string sticks_user_list;      // 异常抬扛推送人
    int    on_line_status;        // 上线状态 系统上线状态 0：下线, 1：上线
    int    is_entity_card;        // 1:实物卡 0：虚拟卡
    int    qr_code_status;        // 1：有效, 0 无效
    string thread_car_parking_id; // 第三方车场id
    int    one_key_lock_status;   // 一键锁车开关: 0-关闭 1-开启
    string charging_standard;     // 收费标准
    int    manager_id;            // 负责人id
    string manager_name;          // 负责人名称
    string manager_tel;           // 负责人电话
    int    channel;               // 来源渠道 1:四格平台 2:美的平台 3:其他

    stuParkingPlaceInfo(): place_id(0), community_id(0), type_id(0), place_nums(0),
        place_area(0.0), place_longitude(0.0), place_latitude(0.0), status(0), parking_flag(0), out_parking_flag(0),
        permit_cards(0), acct_item_type_id(0), fee_item_type_id(0), community_parking_seq(0),
        parking_system_id(0), charge_method(0), expire_gate_value(0), remind_user_id1(0), remind_user_id2(0),
        on_line_status(0), is_entity_card(0), qr_code_status(0), one_key_lock_status(0), manager_id(0), channel(0)
    {}
} stuParkingPlaceInfoTab;

// 车场信息列表
typedef std::vector<stuParkingPlaceInfoTab> vecParkingPlaceInfList;



// 设备设施信息: tb_uhome_equipment_info
typedef struct stuEquipmentInfo
{
    int    equipment_id;          // 设备id
    int    community_id;          // 项目id
    string equipment_code;        // 设备编号
    string equipment_name;        // 设备名称
    string equipment_type_id;     // 设备类型编号
    string equipment_type_desc;   // 设备类型描述:四级分类
    string equipment_brand;       // 设备品牌
    string equipment_model;       // 设备型号
    string equipment_posttion;    // 设备位置
    int    importance;            // 重要程度(1-紧急,2-重要,3-一般,4-不重要)
    string product_date;          // 生产日期
    int    status;                // 状态(1-使用中,2-已处置,3-已入账)
    string use_date;              // 启用日期
    int    use_fulLife;           // 使用年限
    string supplier;              // 供应商
    string serial_number;         // 序列号
    string warranty_period;       // 保修过期日期
    int    equi_status;           // 设备启用状态:0-禁用，1-启用

    stuEquipmentInfo(): equipment_id(0), community_id(0), importance(0), status(0), use_fulLife(0), equi_status(0)
    {}
} stuEquipMentInfoTab;

// 设备设施列表
typedef std::vector<stuEquipMentInfoTab> vecEquipMentInfoList;



// 项目和组织机构关联关系表
typedef struct stuOrganComRel
{
    int    rel_id;           // 与项目关联关系id
    int    organ_id;         // 组织机构标识
    int    virtua_organ_id;  // 虚拟项目ID
    int    community_id;     // 项目ID
    int    link_type;        // 关联类型 1-拥有 2-服务
    string eff_date;         // 生效时间
    string exp_date;         // 失效时间
    int    status;           // 状态
    string create_date;      // 创建时间
    int    create_user_id;   // 创建人
    stuOrganComRel() : rel_id(0), organ_id(0), virtua_organ_id(0), community_id(0), link_type(0),
    status(0), create_user_id(0)
    {}
}stuOrganComRelTab;

// 项目和组织机构关联关系列表
typedef std::vector<stuOrganComRelTab> vecOrganComRelList;




// 自定义区域表: organ_area_rel
typedef struct stuOrganAreaRel
{
    int    custom_area_id; // 自定义区域id
    int    organ_id;       // 组织机构id
    string name;           // 区域名称
    int    status;         // 状态 0-禁用 1-启用
    stuOrganAreaRel() : custom_area_id(0), organ_id(0), status(0)
    {}
}stuOrganAreaRelTab;
// 自定义区域信息列表
typedef std::vector<stuOrganAreaRelTab> vecOrganAreaRelList;



// 车位信息表 :tb_uhome_parking
typedef struct stuParking
{
    int    parking_id;       // 车位id
    int    parking_area_id;  // 车场区域id
    int    place_id;         // 车场id
    string name;             // 车位名称
    string code;             // 车位编号
    string eff_date;         // 生效日期
    string exp_date;         // 失效日期
    int    obj_type;         // 车位类型
    int    obj_status;       // 车位类型状态
    int    status;           // 状态：0-闲置 1-使用 2-私家车位
    string description;      // 描述
    int    parking_type;     // 车位类别
    double use_area;         // 使用面积
    double share_area;       // 公摊面积
    double property_area;    // 产权面积
    int    community_id;     // 项目id
    string thread_parking_id;// 第三方车位id
    string create_time;      // 创建时间
    long   create_user;      // 创建人
    string update_time;      // 更新时间
    long   update_user;      // 更新人

    stuParking(): parking_id(0), parking_area_id(0), place_id(0), obj_type(0), obj_status(0), status(0),
                  parking_type(0), use_area(0.00), share_area(0.00), property_area(0.00),
                  community_id(0),  create_user(0), update_user(0)
    {}
}stuParkingTab;
// 车位信息列表
typedef std::vector<stuParkingTab> vecParkingTabList;



// 客户房屋车位关系表：cust_house_parking_rel
typedef struct stuCustHouseParkRel
{
    int    cust_house_parking_rel_id;   // 客户房屋车位关系id
    int    cust_house_rel_id;           // 客户房屋关系id
    int    parking_id;                  // 车位id
    string eff_date;                    // 使用时间
    string exp_date;                    // 注销时间
    int    user_id;                     // 经办人
    string status;                      // 状态： 1000-有效 1001-无效
    stuCustHouseParkRel() : cust_house_parking_rel_id(0), cust_house_rel_id(0), parking_id(0), user_id(0)
    {}
}stuCustHouseParkRelTab;
// 客户房屋车位关系列表
typedef std::vector<stuCustHouseParkRelTab> vecCustCarRelList;



// 职业信息表
typedef struct stuJobTitle
{
    int    jobid;    // 职位
    string jobname;  // 职位名称
    string jobcode;  // 职位编码
    int    status;   // 状态 1-有效 0-无效
    int    organ_id; // 组织机构id
    stuJobTitle() : jobid(0), status(0), organ_id(0)
    {}
}stuJobTitleTab;
// 职位信息列表
typedef std::vector<stuJobTitleTab> vecJobTitleList;



// TODO 用户表
// 车场设备表:parking_equipment
typedef struct stuParkingEquipment
{
    long   parking_equip_id;       // 主键id
    long   community_id;           // 项目id
    long   place_id;               // 车场id
    long   parking_area_id;        // 区域id
    long   door_id;                // 出入口id
    long   lane_id;                // 车道id
    long   operator_id;            // 录入员工
    string equipment_no;           // 设备编号
    string equipment_name;         // 设备名称
    string equipment_type;         // 设备类型
    string equipment_type_name;    // 设备类型名称
    string equipment_model;        // 设备型号
    string manufacturer;           // 设备厂商
    string equipment_status;       // 设备运行状态 0-正常 1-故障 2-离线
    string third_parking_equip_id; // 第三方设备id
    int    channel;                // 第三方设备渠道
    int    status;                 // 状态
    string description;            // 描述
    string create_time;            // 创建时间
    long   create_user;            // 创建人
    string update_time;            // 更新时间
    long   update_user;            // 修改人

    stuParkingEquipment() : parking_equip_id(0), community_id(0), place_id(0), parking_area_id(0), door_id(0), lane_id(0), operator_id(0),
                            channel(0), status(0), create_user(0), update_user(0)
    {}
}stuParkingEquipmentTab;
// 车场设备列表
typedef std::vector<stuParkingEquipmentTab> vecParkingEquipmentList;



// 车场设备授权表：parking_equip_auth
typedef struct stuParkingEquipAuth
{
    long   equip_auth_id;    // 主键
    long   community_id;     // 项目id
    long   lane_id;          // 车道id
    long   rel_id;           // 关系id
    long   operator_id;      // 录入员工id
    string eff_date;         // 生效时间
    string exp_date;         // 失效时间
    int    status;           // 状态
    string create_time;      // 创建时间
    string update_time;      // 更新时间
    stuParkingEquipAuth(): equip_auth_id(0), community_id(0), lane_id(0), rel_id(0), operator_id(0), status(0){}
}stuParkingEquipAuthTab;

// 车场设备授权信息列表
typedef std::vector<stuParkingEquipAuthTab> vecParkingEquipAuthList;



// 业主停车卡关系表：bill_owner_parking_card_rel
typedef struct stuBillOwnerParkingCardRel
{
    long   rel_id;              // 关系id
    long   card_id;             // 卡id
    long   place_id;            // 车场id
    long   parking_area_id;     // 车场区域id
    long   car_id;              // 车辆id
    long   community_id;        // 项目ID
    string create_date;         // 创建时间
    string update_date;         // 更新时间
    int    status;              // 状态0-无效 1-有效

    stuBillOwnerParkingCardRel(): rel_id(0), card_id(0), place_id(0), parking_area_id(0), car_id(0), community_id(0), status(0)
    {}
}stuBillOwnerParkingCardRelTab;

// 业主停车卡关系列表
typedef std::vector<stuBillOwnerParkingCardRelTab>  vecBillOwnerParkingCardRelList;



// 小区停车卡定义表: bill_parking_card_def
typedef struct stuBillParkingCardDef
{
    long   card_type_id;        // 卡id
    long   organ_id;            // 组织机构id
    long   community_id;        // 小区id
    string card_name;           // 卡名称 
    int    card_effictive_type; // 1-按自然月开卡 2-按非自然月开卡
    int    cycle;               // 周期，单位为月
    string create_time;         // 创建时间
    string update_time;         // 修改时间
    string card_type_code;      // 月卡/季卡/半年卡/年卡
    string unit_name;           // 单位名称
    int    charge_status;       // 0-免费 1-收费
    string costing;             // 卡成本费用,单位分
    int    status;              // 状态：0-无效 1-有效
    string eff_date;            // 生效时间
    string exp_date;            // 失效时间
    int    parking_type;        // 车位类型
    long   place_id;            // 车场ID
    stuBillParkingCardDef() : card_type_id(0), organ_id(0), community_id(0), card_effictive_type(0), cycle(0), charge_status(0), status(0), parking_type(0), place_id(0)
    {}
}stuBillParkingCardDefTab;

// 小区停车卡定义列表
typedef std::vector<stuBillParkingCardDefTab>  vecBillParkingCardDefList;



// 设备类型定义表：tb_uhome_equipment
typedef struct stuTbUhomeEquipment
{
    long    equipment_id;          // 设备模板id
    long    inner_equipment_id;    // 内部编码id
    string  equipment_name;        // 设备模板名称
    string  equipment_type;        // 设备类型
    string  equipment_code;        // 设备模板编码
    long    organ_id;              // 组织机构id
    string  equipment_inner_code;  // 设备内部编码code
    long    up_equipment_id;       // 上级设备id
    string  equipment_inst_type;   // 设备类别
    int     threshold;             // 预警阀值
    long    equipment_template_id; // 模板id
    long    temp_id;
    long    temp_up_id;
    string  f_name3;
    string  f_name2;
    stuTbUhomeEquipment(): equipment_id(0), inner_equipment_id(0), organ_id(0), up_equipment_id(0), threshold(0),
                           equipment_template_id(0), temp_id(0), temp_up_id(0)
    {}
}stuTbUhomeEquipmentTab;
// 设备类型定义列表:
typedef std::vector<stuTbUhomeEquipmentTab>  vecTbUhomeEquipmentList;



// 设备属性表：tb_uhome_equipment_attr
typedef struct stuTbUhomeEquipmentAttr
{
    long   equipment_attr_id;       // 设备属性id
    string equipment_attr_name;     // 设备属性名称
    int    equipment_attr_type;     // 属性类型
    string equipment_attr_code;     // 属性编码
    int    equipment_attr_src_type; // 属性源类别
    long   organ_id;                // 组织机构id
    stuTbUhomeEquipmentAttr() : equipment_attr_id(0), equipment_attr_type(0), equipment_attr_src_type(0), organ_id(0) {}
}stuTbUhomeEquipmentAttrTab;
// 设备属性列表：
typedef std::vector<stuTbUhomeEquipmentAttrTab>  vecTbUhomeEquipmentAttrList;



// 设备属性值表： tb_uhome_equipment_attr_val
typedef struct stuTbUhomeEquipmentAttrVal
{
    long   equipment_attr_val_id;   // 属性值id
    string equipment_attr_value;    // 属性值
    string equipment_attr_val_code; // 属性值编码
    stuTbUhomeEquipmentAttrVal() : equipment_attr_val_id(0) {}
}stuTbUhomeEquipmentAttrValTab;
// 设备属性值列表
typedef std::vector<stuTbUhomeEquipmentAttrValTab>  vecTbUhomeEquipmentAttrValList;



// 设备实例信息表：tb_uhome_equipment_inst
typedef struct stuTbUhomeEquipmentInst
{
    long   equipment_inst_id;              // 设备实例id
    long   equipment_id;                   // 设备模板id
    string equipment_inst_type;            // 设备实例类型
    string equipment_inst_code;            // 设备实例编码
    string equipment_inst_inner_code;      // 设备实例内部编码
    string equipment_inst_name;            // 设备实例名称
    long   organ_id;                       // 组织机构id
    string equipment_inst_brand;           // 设备品牌
    string equipment_inst_size_l;          // 设备尺寸长
    string equipment_inst_size_w;          // 设备尺寸宽
    string equipment_inst_size_h;          // 设备尺寸高
    string equipment_inst_model;           // 设备型号
    string equipment_inst_desc;            // 备注
	int    equipment_inst_status;          // 设备状态
	long   equipment_area_point_id;        // 热点id
    long   up_equipment_inst_id;           // 上级设备实例id
    string equipment_inst_price;           // 入库价格
    int    equipment_count;                // 设备数量
    long   equipment_store_id;             // 设备仓库id
    long   user_id;                        // 使用人员id
    string qrcode_img_name;                //
    string qrcode_img_path;                //
    long   house_id;                       // 房间号
    string position;                       // 设备详细位置
    long set_organ_id;                     //
	string img_path;                       //
    string unit;                           // 如吨,条,件等
    string initial_price;                  // 初始价格 销售价
    string deliver_price;                  // 出库价格
    string check_type;                     // 签到方式1.蓝牙,2二维码,3.密保,4.nfc,5.nfc转蓝牙,0无
    string mac;                            // mac
    string major;                          // major
    string minor;                          // minor
    string max_val;                        // 最大读数
    long community_id;                     // 物理小区id
    long operat_user_id;                   // 设备负责人
    long manage_user_id;                   // 设备管理人
    string exp_date;                       // 设备报废日期
    int send_flag;                         // 提醒标志1为提醒0为不提醒,默认1
	std::string equipment_supplier_id;	// 供应商id
	std::string equipment_supplier_con;	// 供应商联系人
	std::string equipment_supplier_phone;	// 供应商电话
	std::string factory_date;	// 出厂日期
	std::string install_date;	// 安装日期
	std::string equipment_area_id;	// 设备区域id
	std::string equipment_area_name;	// 设备区域名称
	std::string device_id;	// 外部设备ID
	std::string vendor;	// 设备采集供应商
	std::string operat_user_name;	// 设备负责人名称
	std::string manage_user_name;	// 设备管理人名称
	stuTbUhomeEquipmentInst() : equipment_inst_id(0), equipment_id(0), organ_id(0), equipment_inst_status(0),
		equipment_area_point_id(0), up_equipment_inst_id(0), equipment_count(0), equipment_store_id(0),
        user_id(0), house_id(0), set_organ_id(0), community_id(0), operat_user_id(0), manage_user_id(0), send_flag(0)
    {
    }
}stuTbUhomeEquipmentInstTab;
//设备实例信息列表
typedef std::vector<stuTbUhomeEquipmentInstTab>  vecTbUhomeEquipmentInstList;



// 设备实例属性表：tb_uhome_equipment_inst_attr
typedef struct stuTbUhomeEquipmentInstAttr
{
    long   equipment_inst_attr_id; // 设备实例属性id
    long   equipment_inst_id;      // 设备实例id
    long   equipment_attr_id;      // 设备属性id
    string equipment_attr_value;   // 设备属性值
    long   organ_id;               // 组织机构id
    long   set_organ_id;           //
    long   community_id;           // 物理小区id
    stuTbUhomeEquipmentInstAttr() : equipment_inst_attr_id(0), equipment_inst_id(0), equipment_attr_id(0),
        organ_id(0), set_organ_id(0), community_id(0)
    {}
}stuTbUhomeEquipmentInstAttrTab;
// 设备实例属性值列表
typedef std::vector<stuTbUhomeEquipmentInstAttrTab>  vecTbUhomeEquipmentInstAttrList;



// 设备实例关系信息表：equipment_inst_rel
typedef struct stuEquipmentInstRel
{
    long   equipment_inst_rel_id; // 设备实例关系主键
    long   equipment_inst_a_id;   // 设备实例A
    long   equipment_inst_z_id;   // 设备实例B
    int    rel_type;              // 设备实例关系 1000:主从关系
    string status;                // 状态: 1000有效 1100无效
    long   organ_id;              // 组织机构id
    string mod_time;              // 修改时间
    string crt_time;              // 创建时间
    long   community_id;          // 物理小区id
    stuEquipmentInstRel() : equipment_inst_rel_id(0), equipment_inst_a_id(0), equipment_inst_z_id(0), rel_type(0), organ_id(0), community_id(0)
    {}
}stuEquipmentInstRelTab;
// 设备实例关系信息列表
typedef std::vector<stuEquipmentInstRelTab>  vecEquipmentInstRelList;


// 门禁：tb_uhome_door
typedef struct stuTbUhomeDoor
{
    long   door_id;      // 门禁ID
    long   build_id;     // 楼栋ID
    long   community_id; // 小区ID
    string name;         // 门禁名称
    int    flag;         // 门禁标志0-公共门禁 1-私有门禁
    string description;  // 描述
    string create_time;  // 创建时间
    string update_time;  // 更新时间
    string door_id_str;  // 门禁标签
    string unit_name;    // 单元名称
    string syn_time;     //
    int    door_type;    // 门禁类型 1-普通门 2-蓝牙门
    int	   status;		 // 1有效0无效
    string ssid;         // 设备SSID
    string deviceid;     // 设备ID
    string devicetype;   // 设备类型
    stuTbUhomeDoor() : door_id(0), build_id(0), community_id(0), flag(0), door_type(0), status(0)
    {}
}stuTbUhomeDoorTab;
// 门禁列表
typedef std::vector<stuTbUhomeDoorTab> vecTbUhomeDoorList;


// 门禁授权：tb_uhome_user_access
typedef struct stuTbUhomeUserAccess
{
    long   access_id;    // 授权ID
    long   user_id;      // 用户ID
    string tel;          // 电话号码
    long   community_id; // 小区ID
    long   build_id;     // 楼栋ID
    int    status;       // 状态0-禁用1-正在使用
    string start_time;   // 开始时间
    string end_time;     // 结束时间
    string create_person;// 授权人
    string create_time;  // 授权时间
    long   door_id;      // 门禁ID
    int    user_type;    // 用户类型1-注册用户 2-物管用户
    stuTbUhomeUserAccess() : access_id(0), user_id(0), community_id(0), build_id(0), status(0), door_id(0), user_type(0)
    {}
}stuTbUhomeUserAccessTab;
// 门禁授权列表
typedef std::vector<stuTbUhomeUserAccessTab> vecTbUhomeUserAccessList;


// 管家与区域关系：tb_uhome_user_area_rel
typedef struct stuTbUhomeUserAreaRel
{
    long   rel_id;     // 主键
    long   user_id;    // 员工id
    long   area_id;    // 区域id
    string created_at; // 创建时间
    long   created_by; // 操作人id
    stuTbUhomeUserAreaRel(): rel_id(0), user_id(0), area_id(0), created_by(0)
    {}
}stuTbUhomeUserAreaRelTab;
// 管家与区域关系列表
typedef std::vector<stuTbUhomeUserAreaRelTab> vecTbUhomeUserAreaRelList;

// 车辆信息表：tb_uhome_car_info
typedef struct stuTbUhomeCarInfo
{
    long   car_id;           // 车辆id
    long   community_id;     // 小区id
    long   house_id;         // 房屋id
    string user_name;        // 车主
    string room_no;          // 房号
    int    car_select_flag;  // 是否选择已有车辆
    string car_no;           // 车牌号
    string car_colour;       // 车辆颜色
    string car_brand;        // 车辆品牌
    string tel_no;           // 联系电话
    string eff_date;         // 使用时间
    string exp_date;         // 失效时间
    string create_date;      // 创建时间
    long   operator_id;      // 操作员id
    int    status;           // 状态0-无效 1-有效
    long   car_user_id;      // 客户id
    int    is_owner;         // 是否业主1-业主 2-非业主
    long   build_id;         // 楼栋id
    long   unit_id;          // 单元id
    int    lock_status;      // 锁车状态
    int    black_flag;       // 是否黑名单
    string black_reason;     // 黑名单原因
    string black_start_time; // 黑名单开始时间
    string black_end_time;   // 黑名单截至时间
    int    car_type;         // 车辆类型
    string car_no_colour;    // 车牌颜色    
	string identity_card_upside;    //身份证正面
	string identity_card_backside;  //身份证反面
	string driving_license_upside;  //行驶证正面
	string driving_license_baclkside; //行驶证副页
    stuTbUhomeCarInfo() : car_id(0), community_id(0), house_id(0), car_select_flag(0), operator_id(0), status(0), 
                          car_user_id(0), is_owner(0), build_id(0), unit_id(0), lock_status(0), black_flag(0),car_type(0)
    {}
}stuTbUhomeCarInfoTab;
// 车辆信息列表
typedef std::vector<stuTbUhomeCarInfoTab>  vecTbUhomeCarInfoList;


// TODO 客户与电梯门禁关系：
// TODO 员工与电梯关系：
// TODO 员工与门禁关系：

// 车场区域表: tb_uhome_place_area
typedef struct stuTbUhomePlaceArea
{
    long   parking_area_id;         // 区域id
    long   place_id;                // 车场id
    string name;                    // 区域名称
    string code;                    // 区域编码
    int    area_posi_nums;          // 区域车位数
    string floor;                   // 层
    string area;                    // 区域面积
    int    parking_flag;            // 停车标识
    string charging_standard;       // 收费标准
    int    status;                  // 状态 0-无效 1-有效
    string description;             // 描述
    string thread_parking_area_id;  // 第三方车场区域id
    int    permit_cards;            // 最大车位数
    string create_time;             // 创建时间
    long   create_user;             // 创建人
    string update_time;             // 修改时间
    long   update_user;             // 修改人
    long   parent_area_id;          // 父区域ID
    stuTbUhomePlaceArea() : parking_area_id(0), place_id(0), area_posi_nums(0), parking_flag(0), status(0), permit_cards(0), create_user(0), update_user(0),
								parent_area_id(0)
    {}
}stuTbUhomePlaceAreaTab;
// 车场区域列表
typedef std::vector<stuTbUhomePlaceAreaTab> vecTbUhomePlaceAreaList;


// 车道表: parking_lane
typedef struct stuParkingLane
{
    long   lane_id;         // 车道id
    long   community_id;    // 小区id
    long   parking_area_id; // 区域ID
    long   door_id;         // 出入口id
    long   place_id;        // 车场id
    string lane_name;       // 车道名称
    string lane_code;       // 车道编码
    string third_lane_id;   // 第三方车道id
    string create_time;     // 创建时间
    long   create_user;     // 创建人
    string update_time;     // 修改时间
    long   update_user;     // 修改人
    int    status;          // 状态
    string description;     // 描述
    stuParkingLane() : lane_id(0), community_id(0), parking_area_id(0), door_id(0), place_id(0), create_user(0), update_user(0), status(0)
    {}
}stuParkingLaneTab;
// 车道列表
typedef std::vector<stuParkingLaneTab>  vecParkingLaneList;


// 出入口表: parking_door
typedef struct stuParkingDoor
{
    long   door_id;          // 出入口id
    long   community_id;     // 项目id
    long   place_id;         // 车场id
    long   sentry_id;        // 岗亭id
    long   parking_area_id;  // 区域id
    string door_name;        // 出入口名称
    string door_code;        // 出入口编码
    int    door_type;        // 出入口类型: 1-入口 2-出口 3-其他
    string third_door_id;    // 第三方出入口id
    int    status;           // 状态
    string create_time;      // 创建时间
    long   create_user;      // 创建人
    string update_time;      // 更新时间
    long   update_user;      // 更新人
    string description;      // 描述
    stuParkingDoor(): door_id(0), community_id(0), place_id(0), sentry_id(0), parking_area_id(0), door_type(0), status(0), create_user(0), update_user(0)
    {}
}stuParkingDoorTab;
// 出入口列表
typedef std::vector<stuParkingDoorTab> vecParkingDoorList;


// 设备属性与属性值关系表: tb_uhome_equipment_attr_val_rel
typedef struct stuTbUhomeEquipmentAttrValRel
{
    long equipment_attr_val_rel_id; // 关系id
    long equipment_attr_id;         // 属性id
    long equipment_attr_val_id;     // 属性值id
    stuTbUhomeEquipmentAttrValRel() : equipment_attr_val_rel_id(0), equipment_attr_id(0), equipment_attr_val_id(0)
    {}
}stuTbUhomeEquipmentAttrValRelTab;
// 设备属性与属性值关系列表
typedef std::vector<stuTbUhomeEquipmentAttrValRelTab> vecTbUhomeEquipmentAttrValRelList;


// 设备与属性关系表: tb_uhome_equipment_attr_val_rel
typedef struct stuTbUhomeEquipmentAttrRel
{
    long equipment_attr_val_rel_id; // 关系id
    long equipment_id;              // 设备模板id
    long equipment_attr_id;         // 属性id
    long organ_id;                  // 组织机构id
    long equipment_template_id;     // 模板id
    stuTbUhomeEquipmentAttrRel(): equipment_attr_val_rel_id(0), equipment_id(0), equipment_attr_id(0), organ_id(0), equipment_template_id(0)
    {}
}stuTbUhomeEquipmentAttrRelTab;
// 设备与属性关系列表
typedef std::vector<stuTbUhomeEquipmentAttrRelTab> vecTbUhomeEquipmentAttrRelList;


// 停车卡: bill_parking_card
typedef struct stuBillParkingCard
{
    long   card_id;       // 卡id
    long   card_type_id;  // 卡类型id
    long   community_id;  // 小区id
    string eff_date;      // 生效时间
    string exp_date;      // 过期时间
    string card_code;     // 卡编码
    string card_name;     // 卡名称
    int    status;        // 状态0-已注册未激活 1-已激活
    long   operator_id;   // 录入员工id
    string create_date;   // 创建时间
    string update_time;   // 更新时间
    string status_change_time;  // 月卡状态改变时间
    string use_eff_date;        // 月卡充值使用生效时间
    string use_exp_date;        // 月卡充值使用失效时间
    long seq_id;               // 录入渠道
    int state;                  // 费率ID
    int rel_nums;              // 月卡状态
    int fix_parking;           // 关联次数
    long cust_id;              // 是否固定车位
    string channel;            // 业主ID
    string parking_ids;        // 车位ID改为车位ID列表 --修改2018/7/21 for 需求号2326 一卡多车位
    long place_id;             // 车场ID  
    string apply_date;         // 申请时间
    int  pay_month;            // 使用时长
    string hope_effect_date;   // 期望使用时长
    stuBillParkingCard(): card_id(0), card_type_id(0), community_id(0), status(0), operator_id(0), seq_id(0), state(0), rel_nums(0),
		fix_parking(0), cust_id(0), place_id(0), pay_month(0)
    {}
}stuBillParkingCardTab;
// 停车卡列表
typedef std::vector<stuBillParkingCardTab> vecBillParkingCardList;


// 卡类型授权信息: parking_card_type_auth
typedef struct stuParkingCardTypeAuth
{
    long   card_type_auth_id; // 卡类型授权表id
    long   community_id;      // 项目id
    long   card_type_id;      // 卡类型id
    long   lane_id;           // 车道id
    string eff_date;          // 生效时间
    string exp_date;          // 失效时间
    int    status;            // 状态:0-无效,1-有效
    string create_time;       // 创建时间
    long   create_user;       // 创建人
    string update_time;       // 更新时间
    long   update_user;       // 更新人
    long   place_id;          // 车场ID
    long   parking_area_id;   // 车场区域ID
    stuParkingCardTypeAuth(): card_type_auth_id(0), community_id(0), card_type_id(0), 
                              lane_id(0), status(0), create_user(0), update_user(0), place_id(0), parking_area_id(0)
    {}
}stuParkingCardTypeAuthTab;
// 卡类型授权列表
typedef std::vector<stuParkingCardTypeAuthTab> vecParkingCardTypeAuthList;


// 岗亭: parking_sentry
typedef struct stuParkingSentry
{
    long   sentry_id;       // 岗亭ID
    long   community_id;    // 项目ID
    long   place_id;        // 车场ID
    long   parking_area_id; // 区域ID
    string sentry_name;     // 岗亭名称
    string sentry_code;     // 岗亭编码
    int    status;          // 状态
    string third_sentry_id; // 第三方岗亭ID
    string description;     // 描述
    string create_time;     // 创建时间
    long   create_user;     // 创建人
    string update_time;     // 修改时间
    long   update_user;     // 修改人
    stuParkingSentry(): sentry_id(0), community_id(0), place_id(0), parking_area_id(0), status(0), create_user(0), update_user(0)
    {}
}stuParkingSentryTab;
// 岗亭信息列表
typedef std::vector<stuParkingSentryTab> vecParkingSentryList;

// 设备数据采集明细属性: equipment_dt_template_detail_attr
typedef struct stuEquipmentDtTemplateDetailAttr
{
    long   dt_template_detail_attr_id;  // 主键
    long   dt_template_detail_id;       // 设备数据采集模板明细id
    long   equipment_inst_id;           // 设备实例id
    long   equipment_attr_id;           // 数据id
    long   organ_id;                    // 组织机构id
    string equipment_attr_desc;         // 属性描述
    string default_val;                 // 属性默认值
    int    is_select;                   // 是否必填
    double weight;                      // 权重
    string valid_type;                  // 范围
    string valid_val;                   // 校验值
    long   community_id;                // 小区id
    stuEquipmentDtTemplateDetailAttr(): dt_template_detail_attr_id(0), dt_template_detail_id(0), equipment_inst_id(0), equipment_attr_id(0),
                                        organ_id(0), is_select(0), weight(0.0), community_id(0)
    {}
}stuEquipmentDtTemplateDetailAttrTab;
// 设备数据采集明细列表
typedef std::vector<stuEquipmentDtTemplateDetailAttrTab> vecEquipmentDtTemplateDetailAttrList;


// 设备阀值采集明细属性: equipment_threshold_attr
typedef struct stuEquipmentThresHoldAttr
{
    long   thresholdl_attr_id; // 设备数据采集明细属性id
    long   equipment_inst_id;  // 设备实例id
    long   equipment_attr_id;  // 数据id
    long   organ_id;           // 组织机构id
    long   community_id;       // 项目id
    string valid_type;         // 1>2<3=4<>5在范围内6不在范围内0不校验
    string valid_val;          // 校验值
    double weight;             // 权重
    int    status;             // 状态:1有效 0无效
    int    alarm_type;         // 告警方式1告警推送2触发工单
    int    con_time;           // 持续时间(秒)
    stuEquipmentThresHoldAttr(): thresholdl_attr_id(0), equipment_inst_id(0), equipment_attr_id(0), 
                                 organ_id(0), community_id(0), weight(0.0), status(0), alarm_type(0), con_time(0)
    {}
}stuEquipmentThresHoldAttrTab;
// 设备阀值采集明细属性列表
typedef std::vector<stuEquipmentThresHoldAttrTab> vecEquipmentThresHoldAttrList;

// 辅表begin
// 组织机构表(实体)
typedef struct stuTbUhomeOrgan
{
    int    organ_id;         // 组织机构标识
    string name;             // 公司名称
    int    par_id;           // 上级机构ID
    string py_name;          // 机构名称拼音简写
    string contact;          // 联系人
    string tel;              // 联系电话
    string email;            // 公司邮箱
    string address;          // 公司地址
    string reg_no;           // 营业执照注册号
    int    reg_province;     // 注册省
    int    reg_city;         // 注册市
    string reg_time;         // 注册时间
    string busi_license;     // 营业执照扫描件, 存储相对路径
    string tax_reg;          // 税务登记扫描件, 存储相对路径
    string busi_range;       // 经营范围
    int    organ_type;       // 企业类型:1为物业公司，2为商户企业
    int    person;           // 维护人,信息创建更新人
    string description;      // 企业描述
    int    status;           // 状态:0 为无效，1为有效
    string create_time;      // 创建时间
    string update_time;      // 更新时间
    int    level;            // 层级
    string syn_time;         // 数据同步变更时间
    double longitude;        // 经度
    double latitude;         // 纬度
    string company_code;     // 企业代码
    string userdefined_name; // 自定义名称
    string tax_code;         // 纳税编码
    string tax_person_code;  // 纳税人识别号
    stuTbUhomeOrgan() : organ_id(0), par_id(0), reg_province(0), reg_city(0),
    organ_type(0), person(0), status(0), level(0), longitude(0.0), latitude(0.0)
    {}
}stuTbUhomeOrganTab;

// 组织机构关系表 organ_rel
typedef struct stuOrganRel
{
    int    organ_id;      // 组织机构标识
    int    par_id;        // 父节点ID
    string organ_code;    // 组织结构编码
    int    rel_id;        // 关系ID(主键)
    stuOrganRel(): organ_id(0), par_id(0), rel_id(0)
    {}
} stuOrganRelTab;

// 小区区域对应的位置关系表 tb_uhome_area_position
typedef struct stuAreaPosition
{
    int    rel_id;          // 关系ID
    int    community_id;    // 小区标识
    int    area_id;         // 区域ID
    int    position_id;     // 小区位置标识
    int    status;          // 状态: 0-无效 1-有效
    string create_date;     // 创建日期
    int    operation_staff; // 操作员工ID
    stuAreaPosition(): rel_id(0), community_id(0), area_id(0), position_id(0), status(0), operation_staff(0)
    {}
} stuAreaPositionTab;

// 人员信息表 person
typedef struct stuPerson
{
    int    person_id;         // 自然人id
    string person_name;       // 姓名
    int    card_type;         // 证件类型
    string card_nbr;          // 证件号码
    string person_birthday;   // 自然人生日
    int    gender;            // 性别: 1 - 女，2 - 男
    string person_type;       // 自然人还是政企
    string person_phone;      // 个人电话
    string person_work_phone; // 工作电话
    int    add_user_id;       // 创建员工
    string crt_time;          // 创建时间
    int    mod_user_id;       // 修改员工
    string mod_time;          // 最后一次修改时间
    stuPerson(): person_id(0), card_type(0), gender(0), add_user_id(0), mod_user_id(0)
    {}
}stuPersonTab;

// 辅表end

// 月卡类型车位关系表 parking_card_type_parking_rel
typedef struct stuCardTypeParkingRel
{
	long   rel_id;         //关联ID
	long   card_type_id;   //月卡类型ID
	long   community_id;   //项目ID
	long   place_id;       //车场ID
	long   parking_id;     //车位ID
	int    status;         //状态
	string create_date;    //创建时间
	string update_date;    //更新时间

	stuCardTypeParkingRel(): rel_id(0), card_type_id(0), community_id(0), place_id(0), parking_id(0), status(0)
	{ }
}stuCardTypeParkingRelTab;

typedef std::vector<stuCardTypeParkingRelTab> vecCardTypeParkingRelList;

// 楼层表tb_uhome_floor
typedef struct stuTbUhomeFloor
{
	long   	floor_id;		//楼层ID
	long	community_id;	//项目ID
	string 	floor_code;		//楼层编码
	string	floor_name;		//楼层名称
	long 	build_id;		//楼栋ID
	long    unit_id;        //单元标识
	int		status;			//楼层状态
    string  thirdFloorId;   //第三方楼层Id
    int     floor_index;    //楼层顺序
    
    stuTbUhomeFloor(): floor_id(0), community_id(0), build_id(0), status(0), floor_index(0)
	{ }
}stuTbUhomeFloorTab;

typedef std::vector<stuTbUhomeFloorTab> vecStuTbUhomeFloorList;

// 租赁逻辑资源表res_lease
typedef struct stuResLease
{
	long   	res_id;			//空间资源ID
	long	community_id;	//项目ID
	string 	res_code;		//空间资源编码
	string	res_file_code;	//资源档案编号
	string 	res_name;		//空间资源名称
	int		res_type;		//空间资源类型
	int		res_style;		//资源性质
	string	build_area;		//建筑面积
	string	used_area;		//使用面积
	string	bill_area;		//计租面积
	int		bill_mode;      //计租模式
	int		lease_mode;		//是否可租
	int		res_purpose;    //资源用途
	int		busi_status;	//业务状态
	int		res_status;		//空间资源状态
	int		lease_status;	//租赁状态(0关闭1放租)
	long	apartment_id;	//房间:户型ID
	int		hall;           //房间:厅
	int		room;           //房间:室
	int		toilet;         //房间:卫
	int		direction;		//房间:朝向
	long	build_id;		//楼栋ID
	long    unit_id;		//单元ID
	long	floor_id;		//楼层ID
	int     management_type;//经营方式 1.租赁经营，2多种经营
	stuResLease(): res_id(0), community_id(0), res_type(0), res_style(0), bill_mode(0), lease_mode(0), res_purpose(0), busi_status(0), res_status(0),
		lease_status(0), apartment_id(0), hall(0), room(0), toilet(0), direction(0), build_id(0), unit_id(0), floor_id(0), management_type(0)
	{ }
}stuResLeaseTab;

typedef std::vector<stuResLeaseTab> vecStuResLeaseList;

// 账目类型表
typedef struct stuAcctItemType
{
    long	AcctItemTypeId;   // 账目类型ID
    string  AcctItemTypeName; // 账目类型名称
    string  AcctItemTypeCode; // 账目类型编码
    int     status;           // 状态 1有效，其他无效
    stuAcctItemType():AcctItemTypeId(0), status(0)
    {}
}stuAcctItemTypeTab;

typedef std::vector<stuAcctItemTypeTab> vecAcctItemTypeList;

// 费用科目组表
typedef struct stuFeeGroupType
{
    long	feeGroupTypeId;  // 费用科目组ID
    string  feeGroupTypeName;// 费用科目组名称
    long    organId;	     // 组织机构ID
    string  groupCode;		 // 费用科目组编码
    int     status;			 // 状态 1：有效 其他：无效
    string  createTime;		 // 创建时间
    string  updateTime;		 // 更新时间
    int     multiBiz;		 // 是否多项经营：1是，0否
    stuFeeGroupType():feeGroupTypeId(0), organId(0), status(0), multiBiz(0) 
    {}
}stuFeeGroupTypeTab;

typedef std::vector<stuFeeGroupTypeTab> vecFeeGroupTypeList;

// 费用科目表
typedef struct stuFeeItemType
{
    long    organId;		  // 组织机构ID
    long    feeItemTypeId;    // 费用科目ID
    long    groupId;  		  // 费用科目组ID
    string  feeItemTypeName;  // 费用科目组名称
    string  feeItemTypeCode;  // 费用科目编码
    string  englishName;	  // 费用科目英文名称
    int     status;			  // 状态 1：有效 其他：无效
    string  createTime;		  // 创建时间
    double  taxRate;		  // 本金增值税税率
    int     rateDay;		  // 开始计算滞纳金日
    int     rateMonth;		  // 第几个月后开始计算滞纳金
    int     exemptDays;		  // 豁免天数
    double  lfeeRate;		  // 滞纳金率，万分之几（例如：万分之五，则填5）
    double  ltaxRate;		  // 滞纳金增值税税率
    int     lfeeMode;		  // 滞纳金计算模式：1按天，2按月
    int     lfeeDayType;	  // 滞纳金开始计算日期：1常规设置，2自定义设置
    int     lfeeRefType;	  // 滞纳金计算参考时间类型：1应收账期，2应收日期
    int     lfeePrecision;	  // 滞纳金精度：1分，2角，3元
    int     lfeeModMethod;	  // 滞纳金圆整方式：1向下，2向上，3四舍五入
    stuFeeItemType():organId(0), feeItemTypeId(0), groupId(0), status(0), taxRate(0.0), rateDay(0), rateMonth(0), exemptDays(0), lfeeRate(0.0),
       ltaxRate(0.0), lfeeMode(0), lfeeDayType(0), lfeeRefType(0), lfeePrecision(0), lfeeModMethod(0)
    {}
}stuFeeItemTypeTab;

typedef std::vector<stuFeeItemTypeTab> vecFeeItemTypeList;

// 账目类型与费用科目关系表
typedef struct stuBillAcctFeeItem
{
    long    seqId;			  // 关联关系ID
    long    AcctItemTypeId;	  // 账目类型ID
    long    feeGroupTypeId;   // 费用科目组ID
    long    organId;		  // 组织机构ID         --根据费用科目类型查询
    int     status;			  // 状态 1：有效 其他：无效
    string  createTime;		  // 创建时间
    stuBillAcctFeeItem():seqId(0), AcctItemTypeId(0), feeGroupTypeId(0), organId(0), status(0)
    {}
}stuBillAcctFeeItemTab;

typedef std::vector<stuBillAcctFeeItemTab> vecBillAcctFeeItemList;


// 区域字典表
typedef struct stuTbUhomeRegion
{
    int     regionId;			    // 省市区标识
    int     level;	                // 层级:0级为省、1级为市、2级为区
    string  name;                   // 名称
    string  pyName;		            // 拼音简称
    string  code;			        // 编码
    string  remark;		            // 备注
    int     parentRegionId;         // 父标识,-1表示顶级
    string  alias;                  // 别名
    int     status;                 // 状态:0是无效，1是有效
    string  createTime;             // 创建日期
    string  updateTime;             // 更新日期
    stuTbUhomeRegion():regionId(0), level(0), parentRegionId(0), status(0)
    {}
}stuTbUhomeRegionTab;

typedef std::vector<stuTbUhomeRegionTab> vecTbUhomeRegionList;

// 黑白名单
typedef struct stuPersonBlackWhite
{
    int     id;			            // 黑白名单id
    int     organ_id;               // 组织机构id
    int     community_id;	        // 项目id
    string  person_name;            // 人员姓名
    int     person_type;		    // 员工类型：1客户 2员工
    int     obj_id;			        // 员工/客户id
    int     type;		            // 1：黑名单，2：白名单
    int     certi_type;             // 证件类型
    string  certi_nbr;              // 证件号码
    string  cust_phone;             // 客户电话
    string  car_no;                 // 车牌号
    string  head_pic;               // 头像
    string  add_reason;             // 登记原因
    string  del_reason;             // 原因
    int     status;                 // 1有效 2审核 3无效
    string  create_time;            // 登记时间
    string  eff_time;               // 起始日期
    string  exp_time;               // 结束日期
    int     user_id;                // 登记人员
    string  user_name;              // 登记人员姓名
    stuPersonBlackWhite():id(0), organ_id(0), community_id(0), person_type(0),obj_id(0),type(0),certi_type(0),status(0),user_id(0)
    {}
}stuPersonBlackWhiteTab;

typedef std::vector<stuPersonBlackWhiteTab> vecPersonBlackWhiteList;

// 土地
typedef struct stuBlank
{
	long	community_id;	//项目id
	long	blank_id;		//土地Id
	string	third_blank_id;	//第三方土地Id
	string	blank_code;		//土地编码
	string	blank_name;		//土地名称
	int		province;		//所在省
	int		city;			//所在市
	int		region;			//所在区
	string	address;		//土地地址
	string	build_area;		//土地面积
	int 	blank_status;	//土地状态
	int 	resland_type;	//资源土地分类
	string	land_price;		//交地价
	string	the_no;			//土地宗地号
	long	approval_date;	//批准日期
	string	service_life;	//使用年限
	int 	landuse_type;	//用途分类
	int 	landuse;		//土地用途
	int 	mode_oper;		//经营方式
	string	acreage;		//计容面积
	string	land_rate;		//容积率
	int 	is_certificate;	//是否拥有土地证
	long	start_date;		//开始日期
	long	end_date;		//终止日期
	string	redline_area;	//红线面积
	int 	lease_status;	//0:不可租 1:可租
	
    stuBlank():community_id(0), blank_id(0), province(0), city(0), region(0), blank_status(0), resland_type(0),approval_date(0),landuse_type(0),
				landuse(0),mode_oper(0),is_certificate(0), start_date(0), end_date(0), lease_status(0)
    {}
}stuBlankTab;

typedef std::vector<stuBlankTab> vecBlankList;

// 公共区域
typedef struct stuPubArea
{
	long	community_id;	//项目id
	long	pubarea_id;		//公共区域Id
	string	third_pubarea_id;	//第三方公共区域Id
	string	pubarea_code;	//公共区域编码
	string	pubarea_name;	//公共区域名称
	int 	pubarea_type;	//公共区域类型
	string	pub_area;		//公共区域面积
	int 	pubarea_status;	//状态
	
    stuPubArea():community_id(0), pubarea_id(0), pubarea_type(0), pubarea_status(0)
    {}
}stuPubAreaTab;

typedef std::vector<stuPubAreaTab> vecPubAreaList;

// 场地
typedef struct stuField
{
	long	community_id;	//项目id
	long	field_id;		//场地Id
	string	third_field_id;	//第三方场地Id
	string	field_code;		//场地CODE
	string	field_name;		//场地名称
	double	field_area;		//占地面积
	int		field_type;		//场地类型
	string	working_desc;	//营业时间描述
	string	field_desc;		//场地备注
	int 	field_state;		//场地状态
	int 	lease_status;	//0:不可租 1:可租
		
    stuField():community_id(0), field_id(0), field_state(0), lease_status(0)
    {}
}stuFieldTab;

typedef std::vector<stuFieldTab> vecFieldList;

// 广告位
typedef struct stuBillboard
{
	long	community_id;		//项目id
	long	billboard_id;		//广告位Id
	string	third_billboard_id;	//第三方广告位Id
	string	billboard_code;		//广告位CODE
	string	billboard_name;		//广告位名称
	int		billboard_type;		//广告位类型
	int 	billboard_nature;	//广告位性质
	string	billboard_spec;		//规格尺寸
	int 	billboard_state;	//广告位状态
	string	develop_type;		//招商类别
	string	billboard_desc;		//广告位备注
	int 	lease_status;		//0:不可租 1:可租
	
    stuBillboard():community_id(0), billboard_id(0),billboard_type(0), billboard_nature(0), billboard_state(0), lease_status(0)
    {}
}stuBillboardTab;

typedef std::vector<stuBillboardTab> vecBillboardList;

// 员工授权
typedef struct stDoorAdminUserAccess
{
	std::string accessId; //授权标识
	std::string doorId; //门禁标识
	std::string userId; //员工标识
	std::string organId; //组织机构ID
	std::string communityId; //所属项目
	std::string status; //状态  1：正在使用 2：禁用 -1：删除
	std::string startTime; //生效时间，格式 yy-mm-dd hh:MM-ss
	std::string endTime; //失效时间，格式 yy-mm-dd hh:MM-ss
}stDoorAdminUserAccessTab;
typedef std::vector<stDoorAdminUserAccessTab> vecDoorAdminUserAccessTabList;

// 客户门禁授权全量表
typedef struct stDoorUserAccessFull
{
	std::string accessId;	//授权标识
	std::string doorId;		//门禁ID
	std::string doorType;	//授权门禁类型 1:普通门 2：蓝牙门 3：二维码门 4：人脸识别门
	std::string name;		//授权门禁名称
	std::string flag;		//授权门禁标识 0表示大门 1表示楼栋门禁
	std::string ssid;		//授权门禁设备的ssid
	std::string deviceid;	//授权门禁设备的id
	std::string devicetype; //授权门禁设备类型 1: 优家园 2: 亲邻科技 3: 新设备 4: 大豪科技 5: 智锁ikey
	std::string userId;		//授权用户ID
	std::string custId;		//授权客户ID
	std::string custName;	//授权客户姓名
	std::string custType;	//授权客户类型 查看类型
	std::string tel;		//授权客户手机号
	std::string communityId; //项目标识
	std::string communityName; //授权项目名称
	std::string buildId;	//楼栋标识
	std::string buildName;	//授权楼栋名称
	std::string unitId;		//授权单元ID
	std::string unitName;	//授权单元名称
	std::string houseId;	//授权客户房屋ID
	std::string roomNo;		//授权客户房屋号
	std::string status;		//状态 1：正在使用 2：禁用 -1：删除
	std::string startTime;	// 开始时间
	std::string endTime;	//结束时间
	std::string createPerson;//授权人
	std::string createTime;	//授权时间
}stDoorUserAccessFullTab;
typedef std::vector<stDoorUserAccessFullTab> vecDoorUserAccessFullTabList;

typedef struct stCustVisitLog
{
	std::string custVisitId; // 访问信息ID
	std::string custId; // 客户ID
	std::string custName; // 访客姓名
	std::string custPhone; // 访客手机号码
	std::string cardType; // 访客证件类型
	std::string cardNbr; // 访客证件号码
	std::string visitCustId; // 访问客户ID
	std::string visitCustName; // 访问客户姓名
	std::string visitPersonType; // 访问客户性质:1-个人客户2-企业客户
	std::string visitCustPhone; // 访问客户手机号
	std::string visitHouseId; // 访问房间号
	std::string visitBeginTime; // 访问开始时间
	std::string visitEndTime; // 访问结束时间
	std::string crtTime; // COMMENT
	std::string visitNote; // 来访事宜
	std::string visitDesc; // 备注
	std::string leaveTime; // 离场时间
	std::string communityId; // 小区ID
	std::string carId; // 访客车辆id
	std::string carNbr; // 访客车辆号码
	std::string carBrand; // 访客车辆品牌
	std::string carColor; // 访客车辆颜色
	std::string markInUserId; // 进入登记人(员工ID)
	std::string markOutUserId; // 离开登记人(员工ID)
	std::string bookTime; // 预约访问时间
	std::string doorIds; // 门禁ID中间逗号分割
	std::string totalNum;	//访客可通行次数
	std::string facePath;	//人脸头像地址

}stCustVisitLogTab;
typedef std::vector<stCustVisitLogTab> vecstCustVisitLogTabList;


// 岗位信息 tb_uhome_post
typedef struct stuPost
{
	long	post_id;			//岗位Id
	long	organ_id;		//组织机构Id
	string	post_name;		//岗位名称
	string	post_code;		//岗位编码
	long	parent_post_id;	//上级岗位/岗位大类
	int		post_type;		//岗位类型
	string	responsibilities;	//岗位职责
	int		level;			//岗位级别
	string	post_desc;		//岗位概述
	int		status;			//岗位状态 0启用 1禁用
	long	create_by;		//创建人
	string	create_time;		//创建时间
	long	update_by;		//修改人
	string	update_time;		//修改时间

	
    stuPost():post_id(0), organ_id(0),parent_post_id(0), post_type(0), level(0), status(0), create_by(0), update_by(0)
    {}
}stuPostTab;

typedef std::vector<stuPostTab> vecPostList;


// 岗位信息 user_post_rel
typedef struct stuUserPostRel
{
	long	rel_id;		//关系Id
	long	user_id;	//用户Id
	long	post_id;	//岗位id
	long	create_by;	//创建人
	string	create_time;	//创建时间

    stuUserPostRel():rel_id(0), user_id(0),post_id(0), create_by(0)
    {}
}stuUserPostRelTab;

typedef std::vector<stuUserPostRelTab> vecUserPostRelList;


// 设备属性与组织机构关系表 equipment_attr_organ_rel
typedef struct stuEquipmentAttrOrganRel
{
	string equipment_attr_organ_rel_id;
	string equipment_id;
	string equipment_attr_id;
	string organ_id;
	string crt_time;
	string equipment_attr_src_type;
	string check_type;			//1为巡检,2为保养,3巡检保养都适用
	string community_type;		//适用业态,多个业态中间以逗号分隔
	string default_val;			//属性默认值
	string default_flag;		//是否默认1默认0不默认
	string equipment_name;		//设备名称
	string equipment_attr_name;	//属性名称
	string organ_name;			//组织机构名称
	string equipment_attr_type; //属性类型
	string str_export;			//0不可导 1 可导出
	
}stuEquipmentAttrOrganRelTab;

typedef std::vector<stuEquipmentAttrOrganRelTab> vecEquipmentAttrOrganRelList;


// 设备类型与组织机构关系 equipment_organ_rel
typedef struct stuEquipmentOrganRel
{
	string equipment_organ_rel_id;
	string equipment_id;
	string organ_id;
	string crt_time;
	string organ_name;//组织机构名称
	string equipment_name;//设备名称
	string up_node_id;//上级节点id，物业下第一级节点，up_node_id为-1
	string up_node_name;//上级节点名称',
	string equipment_code_type;//设备管控类别
	string equipment_ids;//上级及本级equipment_id拼成的字符串
	string equipment_names;//当前节点全名称
	string copy_equipment_id;//复制来源设备类型id
	
}stuEquipmentOrganRelTab;

typedef std::vector<stuEquipmentOrganRelTab> vecEquipmentOrganRelList;

// 数据库表结构体 end


// 内部消息报文根节点字段
typedef struct
{
    string strBaseCode;    // 业务系统编码
    string strDataArea;    // 数据分类编码
    string strChangeType;  // 更新类型 1-新增 2-更新 3-删除
    string strChangeID;    // 变更实例ID
    long   iMsgOrganId;    // 针对拆分出来的每条消息实际所属的组织结构id,在组装json数据进行设置。
} stuRetMsgRoot;

#endif
