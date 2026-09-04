@0xda36de28019b57c4;

interface Query {
    struct Request {
        machine @0 :UInt8;
        exp @1 :Text;
    }
    
    struct Response {
        response @0 :Text;
    }

    query @0 (params: Request) -> (result: Response);
}
