// Deliberately use a different configured read size. The input rows determine bytes read.
var home = org.apache.logging.log4j.ThreadContext.get("home_dir");
var items = home + "/log/diff-seed/items.csv";
var count = 5;
PreconditionLoad
    .config({item: {data: {size: "4KB"}, output: {path: "/diff"}}})
    .config({
        item: {output: {file: items}},
        load: {step: {id: "diff-seed"}, op: {type: "create", limit: {count: count}}}
    })
    .run();

ReadLoad
    .config({item: {data: {size: "1KB"}}})
    .config({
        item: {input: {file: items}},
        load: {step: {id: "diff-read"}, op: {type: "read", limit: {count: count}}}
    })
    .run();
