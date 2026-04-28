#pragma once
#include <iostream>

class Logger
{
public:
    // Turn on by default. inline static is supported in C++17. No need to implement in *.cpp
    static inline bool enable_info = true;
};

// Macro Wrapper
#define LOG_INFO(msg)                      \
    do                                     \
    {                                      \
        if (Logger::enable_info)           \
        {                                  \
            std::cout << msg << std::endl; \
        }                                  \
    } while (0)