#include "../include/event.h"
#include "../include/json.hpp"
#include <iostream>
#include <fstream>
#include <string>
#include <map>
#include <vector>
#include <sstream>
#include <cstring>
#include <iomanip>
#include <ctime>

using namespace std;
using json = nlohmann::json;

// Helper function to parse date time string to epoch
int parse_date_time(const std::string &date_str)
{
    try
    {
        // Try parsing as epoch timestamp first
        if (date_str[0] == '-' || std::all_of(date_str.begin(), date_str.end(), ::isdigit))
        {
            // Modified to handle negative timestamps
            try
            {
                return std::stoll(date_str);
            }
            catch (const std::exception &e)
            {
                std::cerr << "Failed to parse epoch timestamp: " << e.what() << std::endl;
                return 0;
            }
        }

        // Parse as formatted date string
        std::tm tm = {};
        std::istringstream ss(date_str);
        ss >> std::get_time(&tm, "%d/%m/%y %H:%M");
        if (ss.fail())
            throw std::runtime_error("Failed to parse date");
        return std::mktime(&tm);
    }
    catch (...)
    {
        std::cerr << "Failed to parse date: " << date_str << std::endl;
        return 0;
    }
}

Event::Event(std::string channel_name, std::string city, std::string name, int date_time,
             std::string description, std::map<std::string, std::string> general_information)
    : channel_name(channel_name), city(city), name(name),
      date_time(date_time), description(description), general_information(general_information), eventOwnerUser("")
{
}

Event::~Event()
{
}

void Event::setEventOwnerUser(std::string setEventOwnerUser)
{
    eventOwnerUser = setEventOwnerUser;
}

const std::string &Event::getEventOwnerUser() const
{
    return eventOwnerUser;
}

const std::string &Event::get_channel_name() const
{
    return this->channel_name;
}

const std::string &Event::get_city() const
{
    return this->city;
}

const std::string &Event::get_name() const
{
    return this->name;
}

int Event::get_date_time() const
{
    return this->date_time;
}

const std::map<std::string, std::string> &Event::get_general_information() const
{
    return this->general_information;
}

const std::string &Event::get_description() const
{
    return this->description;
}

Event::Event(const std::string &frame_body)
    : channel_name(""), city(""), name(""), date_time(0), description(""),
      general_information(), eventOwnerUser("")
{
    stringstream ss(frame_body);
    string line;
    string eventDescription;
    map<string, string> general_information_from_string;
    bool inGeneralInformation = false;

    while (getline(ss, line, '\n'))
    {
        vector<string> lineArgs;
        if (line.find(':') != string::npos)
        {
            split_str(line, ':', lineArgs);
            string key = lineArgs.at(0);
            string val;
            if (lineArgs.size() == 2)
            {
                val = lineArgs.at(1);
            }
            if (key == "user")
            {
                eventOwnerUser = val;
            }
            if (key == "channel name")
            {
                channel_name = val;
            }
            if (key == "city")
            {
                city = val;
            }
            else if (key == "event name")
            {
                name = val;
            }
            else if (key == "date time")
            {
                // Try to parse as string first
                date_time = parse_date_time(val);
                if (date_time == 0)
                {
                    // If string parsing fails, try as direct number
                    try
                    {
                        date_time = std::stoi(val);
                    }
                    catch (const std::exception &e)
                    {
                        std::cerr << "Failed to parse date time: " << e.what() << std::endl;
                    }
                }
            }
            else if (key == "general information")
            {
                inGeneralInformation = true;
                continue;
            }
            else if (key == "description")
            {
                while (getline(ss, line, '\n'))
                {
                    eventDescription += line + "\n";
                }
                description = eventDescription;
            }

            if (inGeneralInformation)
            {
                general_information_from_string[key.substr(1)] = val;
            }
        }
    }
    general_information = general_information_from_string;
}

void Event::split_str(const std::string &str, char delimiter, std::vector<std::string> &out) const
{
    std::stringstream ss(str);
    std::string token;
    while (std::getline(ss, token, delimiter))
    {
        out.push_back(token);
    }
}

names_and_events parseEventsFile(std::string json_path)
{
    std::ifstream f(json_path);
    json data = json::parse(f);

    std::string channel_name = data["channel_name"];
    std::vector<Event> events;

    for (auto &event : data["events"])
    {
        std::string name = event["event_name"];
        std::string city = event["city"];

        // Handle date_time conversion
        int date_time = 0;
        try
        {
            auto &dt = event["date_time"];
            std::string dt_str;

            if (dt.is_string())
            {
                dt_str = dt.get<std::string>();
                date_time = parse_date_time(dt_str);
            }
            else if (dt.is_number())
            {
                date_time = dt.get<int64_t>();
            }
        }
        catch (const std::exception &e)
        {
            std::cerr << "[ERROR] Failed to parse date_time: " << e.what() << std::endl;
            continue;
        }

        std::string description = event["description"];
        std::map<std::string, std::string> general_information;

        for (auto &update : event["general_information"].items())
        {
            if (update.value().is_boolean())
            {
                general_information[update.key()] = update.value().get<bool>() ? "true" : "false";
            }
            else if (update.value().is_string())
            {
                general_information[update.key()] = update.value().get<std::string>();
            }
            else
            {
                general_information[update.key()] = update.value().dump();
            }
        }

        events.push_back(Event(channel_name, city, name, date_time, description, general_information));
    }

    names_and_events events_and_names{channel_name, events};
    return events_and_names;
}