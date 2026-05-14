#############编译选项######################
CC  = gcc
CPP = g++
DEBUG = -g
CXXFLAGS = -m64 -O0 -fPIC -fno-strict-aliasing -std=c++11 -rdynamic

#############目录配置######################
COMMROOT=/public/uhome/ldh/code
PATH_HOME = ..
PUBLIC_INC_PATH=../../public/include
PUBLIC_LIB_PATH=../../public/lib
#GLIBC214 = ../lib/

###########头文件和依赖库##################
INC_MQ     = -I$(PUBLIC_INC_PATH)/rocketmqclientcpp
INC_MYSQL  = -I$(PUBLIC_INC_PATH)/mysqlconnector
INC_GLOG   = -I$(PUBLIC_INC_PATH)/glog
INC_RAPIDJSON   = -I$(PUBLIC_INC_PATH)/rapidjson
INC_BP 	   = -I$(PUBLIC_INC_PATH)/basepublic
INC_ICE    = -I$(PUBLIC_INC_PATH)/Ice-3.6.3/include

INC = -I$(PUBLIC_INC_PATH) -I$(PATH_HOME)/include $(INC_BOOST) $(INC_GLOG) $(INC_MQ) $(INC_MYSQL) $(INC_BP) $(INC_RAPIDJSON) $(INC_ICE)
#LIB = -L$(PUBLIC_LIB_PATH) -lglog -lmysqlcppconn -lz -lrt -lprotobuf -lpthread -lbp -lrocketmq -levent -ljsoncpp -lboost_log -lboost_serialization -lboost_iostreams -lboost_log_setup
LIB = -L$(PUBLIC_LIB_PATH)  -lglog -lmysqlcppconn -lz -lrt -lprotobuf -lpthread -lbp -ldl -lcurl -L$(COMMROOT)/icebase++11/lib -licebase++11 -lIce++11.36 -lIceUtil++11.36\
	  -Wl,-rpath,$(PUBLIC_LIB_PATH) $(PUBLIC_LIB_PATH)/librocketmq.a $(PUBLIC_LIB_PATH)/libSignature.a \
	  /usr/local/lib/libboost_atomic.a /usr/local/lib/libboost_thread.a /usr/local/lib/libboost_system.a /usr/local/lib/libboost_chrono.a /usr/local/lib/libboost_date_time.a \
	  /usr/local/lib/libboost_log.a /usr/local/lib/libboost_log_setup.a /usr/local/lib/libboost_regex.a /usr/local/lib/libboost_serialization.a /usr/local/lib/libboost_filesystem.a \
	  /usr/local/lib/libboost_locale.a /usr/local/lib/libboost_iostreams.a \
          ${PUBLIC_LIB_PATH}/libevent.a ${PUBLIC_LIB_PATH}/libevent_core.a ${PUBLIC_LIB_PATH}/libevent_extra.a ${PUBLIC_LIB_PATH}/libevent_pthreads.a ${PUBLIC_LIB_PATH}/libevent_openssl.a \
          /usr/local/lib/libjsoncpp.a 

######### Conversions #####################
.SUFFIXES:	.cpp .cc .o 

.c.o:
	$(CC) $(DEBUG) $(CXXFLAGS) $(INC) -c $<
.cc.o:
	$(CPP) $(DEBUG) $(CXXFLAGS) $(INC) -c $<
.cpp.o:
	$(CPP) $(DEBUG) $(CXXFLAGS) $(INC) -c $<

######### 源码文件 ########################
CCSRCS    = EntryProtocol.pb.cc 
CPPSRCS   = $(wildcard *.cpp )
CCGENOBJS = ${CCSRCS:.cc=.o} ${CSRCS:.c=.o} ${CPPSRCS:.cpp=.o}

DEBUG_SRCS   = servicedb.cpp msg.cpp msg_table.cpp msgdealer.cpp MqMsgListener.cpp MqMsgSend.cpp MsgCenter.cpp EntryProtocol.pb.cc SubscribeAuth.cpp
DEBUG_OBJS   = $(patsubst %.cpp,%.o, $(patsubst %.cc,%.o, $(patsubst %.c,%.o, $(DEBUG_SRCS))))

MAINOBJS=$(CCGENOBJS)
MAIN=MsgCenterServer

DEBUG_TARGET=MsgCenterDebug

##########编译指令#########################
all:server release

clean:
	rm -rf *.o *.a $(MAIN) $(DEBUG_TARGET)  ../obj/*

server: $(MAINOBJS)
	$(CPP) $(DEBUG) -o $(MAIN) $(MAINOBJS) $(LIB)

#debug: $(DEBUG_OBJS)
#	$(CPP) $(DEBUG) -o $(DEBUG_TARGET) $(DEBUG_OBJS) $(LIB)
release:
	mkdir -p ../obj
#	cp -u $(MAIN) MsgCenterConfig.conf msgcenter_monitor.sh run_server.sh env.sh  ../obj

