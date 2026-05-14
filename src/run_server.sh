

#!/bin/sh
# 消息分发中心运行脚本
# ./run_mc.sh [startall | stopall | killall | disp]
# USER=

#执行环境变量
source ./env.sh


case  $# in
0)
    echo "usage: ./run_mc.sh [startall | stopall | killall | disp]" >&2

    ps -ef | head -1
    ps -ef | grep -w "msgcenter_monitor.sh" | grep -v grep
    ps -ef | grep -w "MsgCenterServer"  | grep -v grep

    exit 0
    ;;

1)
    case $1 in
    #启动监控及服务
    startall)
        echo "start MsgCenter all services..."

        #消息分发中心主服务
        already=`ps -ef | grep -w "MsgCenterServer" | grep -v grep`
        if [ "$already" != "" ] ; then
            echo "MsgCenterServer already runned.Please stop it first."
        else
            echo "run MsgCenterSever"
            ./MsgCenterServer
            if [ $? != 0 ] ; then
                exit 0
            fi
        fi

        #消息分发中心监控服务
        already=`ps -ef | grep -w "msgcenter_monitor.sh" | grep -v grep`
        if [ "$already" != "" ] ; then
            echo "msgcenter_monitor.sh already runed.Please stop it first."
        else
            echo "run msgcenter_monitor.sh"
            sh ./msgcenter_monitor.sh &
            if [ $? != 0 ] ; then
                exit 0
            fi
        fi

        echo "Services startall done..."
        ;;

    #停止服务
    stopall)
        echo "Do you really want to stop all MsgCenter services? (y/n) :"
        read ans
        if [ "$ans" = "y" ] ; then
            echo "stop all services..."

            ps -ef | grep -w "msgcenter_monitor.sh" | awk '{print $2}' | xargs kill -9 > /dev/null 2>&1
            ps -ef | grep -w "MsgCenterServer"  | awk '{print $2}' | xargs kill -9 > /dev/null 2>&1

            echo "Services stopall done..."
        else
            echo "Stop request cancelled."
        fi
        ;;

    #强制杀死服务
    killall)
        echo "kill all sercices..."
        ps -ef | grep -w "msgcenter_monitor.sh" | awk '{print $2}' | xargs kill -9 > /dev/null 2>&1
        ps -ef | grep -w "MsgCenterServer"  | awk '{print $2}' | xargs kill -9 > /dev/null 2>&1

        echo "Services kill done"
        ;;

    #显示运行信息
    disp)
        ps -ef | head -1
        ps -ef | grep -w "msgcenter_monitor.sh" | grep -v grep
        ps -ef | grep -w "MsgCenterServer"  | grep -v grep
        ;;

    esac
    ;;

*)
    usage
    ;;
esac

