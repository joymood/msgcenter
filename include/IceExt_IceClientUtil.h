#ifndef __IceExt__IceClientUtil_h__
#define __IceExt__IceClientUtil_h__

#include <string>
#include <Ice/Ice.h>
#include<pthread.h>

namespace IceExt
{
class IceClientUtil
{
public:
	static IceClientUtil * GetInstance();
	virtual int initialize(int, char*[],const char*);
	virtual void destroy();
	Ice::ObjectPrx stringToProxy(std::string& id);

protected:
    IceClientUtil()
	{
		_communicator = 0;
		pthread_mutex_init (&m_lock, NULL);
	}
private:
	Ice::CommunicatorPtr getCommunicator(std::string &id,char *pserverName);

	
	static IceClientUtil* m_pInstance;
	Ice::CommunicatorPtr _communicator;//DEFAULT

	std::map<std::string,Ice::CommunicatorPtr> ccmap;
	Ice::InitializationData m_InitiData;

	pthread_mutex_t m_lock;
};
}

#endif