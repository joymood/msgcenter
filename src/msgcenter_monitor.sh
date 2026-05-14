#执行命令: sh ./msgcenter_monitor.sh &
#USER=
  
while true
do
  
sleep 300
 
co=`ps -ef|grep -w "MsgCenterServer" | grep -v grep | wc -l`
 
if [ $co -eq 0 ] 
then
    source ./env.sh                                                                                                                    
    echo "rescue MsgCenterServer"
    nohup ./MsgCenterServer &
fi
 
done
