public class Worker {
    public static void main(String args[]) throws Exception {
        String host;
        int port;
        if (args.length > 0)
            host = args[0];
        else
            host = "localhost";

        if (args.length > 1) {
            port = Integer.parseInt(args[1]);
        } else {
            port = 9090;
        }
    }
}
