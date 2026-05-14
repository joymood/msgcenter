#############编译选项######################
CC  = gcc
CPP = g++
DEBUG = -g
CXXFLAGS = -Wall -m64 -O0 -fPIC -fno-strict-aliasing -std=c++11 -rdynamic -DLOG_OUT_STDIO

#############目录配置######################
PATH_HOME = ..
PUBLIC_INC_PATH=../../public/include
PUBLIC_LIB_PATH=../../public/lib

###########头文件和依赖库##################
INC_MQ     = -I$(PUBLIC_INC_PATH)/rocketmqclientcpp
INC_MYSQL  = -I$(PUBLIC_INC_PATH)/mysqlconnector
INC_GLOG   = -I$(PUBLIC_INC_PATH)/glog
INC_RAPIDJSON   = -I$(PUBLIC_INC_PATH)/rapidjson
INC_BP = -I$(PUBLIC_INC_PATH)/basepublic

INC = -I$(PUBLIC_INC_PATH) -I$(PATH_HOME)/include $(INC_BOOST) $(INC_GLOG) $(INC_MQ) $(INC_MYSQL) $(INC_BP) $(INC_RAPIDJSON)
#LIB = -L$(PUBLIC_LIB_PATH) -lglog -lmysqlcppconn -lz -lrt -lprotobuf -lpthread -lbp -lrocketmq -levent -ljsoncpp -lboost_log -lboost_serialization -lboost_iostreams -lboost_log_setup
LIB = -L$(PUBLIC_LIB_PATH) -Wl,-rpath,$(PUBLIC_LIB_PATH) $(PUBLIC_LIB_PATH)/librocketmq.a $(PUBLIC_LIB_PATH)/libSignature.a -lglog -lmysqlcppconn -lz -lrt -lprotobuf -lpthread -lbp -ldl \
	  /usr/local/lib/libboost_atomic.a /usr/local/lib/libboost_thread.a /usr/local/lib/libboost_system.a /usr/local/lib/libboost_chrono.a /usr/local/lib/libboost_date_time.a \
	  /usr/local/lib/libboost_log.a /usr/local/lib/libboost_log_setup.a /usr/local/lib/libboost_regex.a /usr/local/lib/libboost_serialization.a /usr/local/lib/libboost_filesystem.a \
	  /usr/local/lib/libboost_locale.a /usr/local/lib/libboost_iostreams.a /usr/local/lib/libevent.a /usr/local/lib/libevent_core.a /usr/local/lib/libevent_extra.a \
	  /usr/local/lib/libevent_pthreads.a /usr/local/lib/libevent_openssl.a /usr/local/lib/libjsoncpp.a 

######### Conversions #####################
.SUFFIXES:	.cpp .cc .o 

.c.o:
	$(CC) $(DEBUG) $(CXXFLAGS) $(INC) -c $<
.cc.o:
	$(CPP) $(DEBUG) $(CXXFLAGS) $(INC) -c $<
.cpp.o:
	$(CPP) $(DEBUG) $(CXXFLAGS) $(INC) -c $<

######### 源码文件 ########################

DEBUG_SRCS   = $(PATH_HOME)/src/servicedb.cpp $(PATH_HOME)/src/msg.cpp $(PATH_HOME)/src/msg_table.cpp $(PATH_HOME)/src/msgdealer.cpp MockMqMsgListener.cpp \
$(PATH_HOME)/src/MqMsgSend.cpp MsgCenterTest.cpp $(PATH_HOME)/src/EntryProtocol.pb.cc $(PATH_HOME)/src/SubscribeAuth.cpp

#DEBUG_OBJS   = $(patsubst %.cpp,%.o, $(patsubst %.cc,%.o, $(patsubst %.c,%.o, $(notdir $(DEBUG_SRCS)))))
DEBUG_OBJS   = $(patsubst %.cpp,%.o, $(patsubst %.cc,%.o, $(patsubst %.c,%.o, $(DEBUG_SRCS))))
MAINOBJS=$(CCGENOBJS)
MAIN=MsgCenterServer

DEBUG_TARGET=MsgCenterTest

##########编译指令#########################
all: debug

clean:
	rm -rf *.o *.a $(MAIN) $(DEBUG_TARGET)  ../obj
	
debug: $(DEBUG_OBJS)
	$(CPP) $(DEBUG) -o $(DEBUG_TARGET) $(notdir $(DEBUG_OBJS)) $(LIB)

