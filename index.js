const fs = require("fs");
const zlib = require("zlib");
const { pipeline } = require("stream");
const http = require("http");


// PART 1
// 1
const readable = fs.createReadStream("./big.txt");
readable.on("data", (chunk) => {
  console.log("Chunk received:", chunk.toString());
});
readable.on("end", () => {
  console.log("Finished reading the file.");
});

// 2
const readSource = fs.createReadStream("./source.txt");
const writeDest = fs.createWriteStream("./dest.txt");
readSource.pipe(writeDest);
writeDest.on("finish", () => {
  console.log("File copied using streams");
});

// 3
pipeline(
  fs.createReadStream("./data.txt"),
  zlib.createGzip(),
  fs.createWriteStream("./data.txt.gz"),
  (err) => {
    if (err) console.error("Something went wrong:", err);
    else console.log("File compressed successfully.");
  }
);






// PART 2
const FILE = "./users.json";

function readUsers() {
  const fileContent = fs.readFileSync(FILE, "utf-8");
  return JSON.parse(fileContent);
}

function writeUsers(users) {
  fs.writeFileSync(FILE, JSON.stringify(users, null, 2));
}

function getBody(req) {
  return new Promise((resolve) => {
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => { resolve(JSON.parse(body || "{}")); });
  });
}

const server = http.createServer(async (req, res) => {
  res.setHeader("Content-Type", "application/json");

  // 4
  if (req.method === "GET" && req.url === "/user") {
    const users = readUsers();
    return res.end(JSON.stringify(users));
  }

  // 5
  const getOneMatch = req.url.match(/^\/user\/(\d+)$/);
  if (req.method === "GET" && getOneMatch) {
    const id = parseInt(getOneMatch[1]);
    const users = readUsers();
    const user = users.find((u) => u.id === id);
    if (!user) return res.end(JSON.stringify({ message: "User not found." }));
    return res.end(JSON.stringify(user));
  }

  // 1
  if (req.method === "POST" && req.url === "/user") {
    const body = await getBody(req);
    const users = readUsers();
    if (users.find((u) => u.email === body.email))
      return res.end(JSON.stringify({ message: "Email already exists." }));
    const newUser = {
      id: users.length > 0 ? users[users.length - 1].id + 1 : 1,
      name: body.name,
      age: body.age,
      email: body.email,
    };
    users.push(newUser);
    writeUsers(users);
    return res.end(JSON.stringify({ message: "User added successfully." }));
  }

  // 2
  const patchMatch = req.url.match(/^\/user\/(\d+)$/);
  if (req.method === "PATCH" && patchMatch) {
    const id = parseInt(patchMatch[1]);
    const body = await getBody(req);
    const users = readUsers();
    const index = users.findIndex((u) => u.id === id);
    if (index === -1) return res.end(JSON.stringify({ message: "User ID not found." }));
    if (body.name)  users[index].name  = body.name;
    if (body.age)   users[index].age   = body.age;
    if (body.email) users[index].email = body.email;
    writeUsers(users);
    return res.end(JSON.stringify({ message: "User updated successfully." }));
  }

  // 3
  const deleteMatch = req.url.match(/^\/user\/(\d+)$/);
  if (req.method === "DELETE" && deleteMatch) {
    const id = parseInt(deleteMatch[1]);
    const users = readUsers();
    const index = users.findIndex((u) => u.id === id);
    if (index === -1) return res.end(JSON.stringify({ message: "User ID not found." }));
    users.splice(index, 1);
    writeUsers(users);
    return res.end(JSON.stringify({ message: "User deleted successfully." }));
  }

  res.end(JSON.stringify({ message: "Route not found." }));
});

server.listen(3000, () => console.log("Server is running on port 3000"));




// PART 3
// 1 - Event Loop
// A loop that keeps checking if there is any task to run.
// Picks callbacks from the queue and runs them when the call stack is empty.

// 2 - Libuv
// A C library Node.js is built on.
// Handles async I/O, thread pool, timers, and the event loop itself.

// 3 - Async under the hood
// You call fs.readFile() → Node gives it to Libuv → Libuv runs it in background
// When done → callback goes to event queue → event loop runs it.

// 4 - Call Stack vs Event Queue vs Event Loop
// Call Stack  → where code runs, one line at a time
// Event Queue → where finished callbacks wait
// Event Loop  → when stack is empty, takes from queue and runs it

// 5 - Thread Pool
// Libuv has 4 threads by default for heavy tasks like file I/O and crypto.
// Change size: UV_THREADPOOL_SIZE=8 node server.js
// Or in code:  process.env.UV_THREADPOOL_SIZE = 8;

// 6 - Blocking vs Non-Blocking
// Blocking     → fs.readFileSync()  → stops everything until done
// Non-Blocking → fs.readFile()      → moves on, runs callback later