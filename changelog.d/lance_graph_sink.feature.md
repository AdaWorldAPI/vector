Added a `lance_graph` sink, which hands log events to a [lance-graph](https://github.com/AdaWorldAPI/lance-graph)
table in the same process, without serializing them. It is behind the `sinks-lance_graph` feature, off by
default, and needs a program that runs Vector as a library and passes the table in.

authors: AdaWorldAPI
