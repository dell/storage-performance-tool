var parentConfig_1 = {
  "storage" : {
    "net" : {
      "node" : {
        "port" : 9020
      }
    },
    "driver" : {
      "type" : "s3"
    }
  }
};

var cmd_1 = new java.lang.ProcessBuilder()
    .command("/bin/sh", "-c", "sleep ${WAIT_TIME}")
    .inheritIO()
    .start();
cmd_1.waitFor();

Load
    .config(parentConfig_1)
    .config({
      "item" : {
        "data" : {
          "size" : "10KB"
        },
        "output" : {
          "file" : "" + MONGOOSE_DIR + "/log/MAX-W10KB/items.csv"
        }
      },
      "storage" : {
        "driver" : {
          "limit" : {
            "concurrency" : 70
          }
        }
      },
      "load" : {
        "step" : {
          "limit" : {
            "time" : RUN_TIME_FOR_SMALL_OBJ
          },
          "id" : "MAX-W10KB"
        }
      }
    })
    .run();

ReadLoad
    .config(parentConfig_1)
    .config({
      "item" : {
        "data" : {
          "size" : "10KB",
          "verify" : true
        },
        "input" : {
          "file" : "" + MONGOOSE_DIR + "/log/MAX-W10KB/items.csv"
        }
      },
      "storage" : {
        "driver" : {
          "limit" : {
            "concurrency" : 160
          }
        }
      },
      "load" : {
        "op" : {
          "shuffle" : true,
          "recycle" : { "mode" : false }
        },
        "step" : {
          "limit" : {
            "time" : RUN_TIME
          },
          "id" : "MAX-R10KB"
        }
      }
    })
    .run();
