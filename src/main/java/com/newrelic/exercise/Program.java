package com.newrelic.exercise;


public class Program {

    public static void main(String[] args) {
        // set up config with defaults
        NumberServerOptions options = new NumberServerOptions();
        options.ServerPort = 4000;
        options.ConcurrentClients = 5;
        options.LogFile = "numbers.log";
        options.StatusInterval = 10;

        NumberServer server = new NumberServer(options);
        try {
            server.Run();  // blocks until someone sends "terminate"
        } catch (Exception ex) {
            ex.printStackTrace(System.err);
            System.exit(1);
        }
    }
}
