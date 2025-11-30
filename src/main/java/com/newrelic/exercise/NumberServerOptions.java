package com.newrelic.exercise;


// config options for the server
public class NumberServerOptions {
    public int ServerPort = 4000;
    public int ConcurrentClients = 5;  // max simultaneous clients
    public String LogFile = "numbers.log";
    public int StatusInterval = 10;  // seconds between stat reports
}
