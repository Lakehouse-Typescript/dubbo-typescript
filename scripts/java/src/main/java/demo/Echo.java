package demo;

import com.google.protobuf.StringValue;

public interface Echo {
    StringValue echo(StringValue value);
    StringValue echoJson(StringValue value);
}
