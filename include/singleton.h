#ifndef __H_SINGLETON_H__
#define __H_SINGLETON_H__

//单列模板化
template <class T>
class Singleton
{
private:
    Singleton() = default;
    ~Singleton() = default;
    Singleton(const Singleton&)=delete;
    Singleton& operator=(const Singleton&)=delete;
 
public:
    static T* instance()
    {
        if (_instance == nullptr)
        {
            _instance = new T();
        }
        return _instance;
    }
 
private:
    static T* _instance;
};


template <class T>
T* Singleton<T>::_instance = nullptr;

#endif //__H_SINGLETON_H___

