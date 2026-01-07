#include <iostream>
#include <fstream>
#include <string>
#include <vector>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <cstring>
#include <ctime>
#include <csignal>
#include <pthread.h>
#include <mqueue.h>
#include <fcntl.h>
#include <algorithm>
#include <cerrno>
#include <atomic>


#define shm_key 0x4D58        // A unique key to identify the shared memory segment
#define maxuser 5             // Maximum number of concurrent users allowed
#define namelen 64            // Max length for user IDs and queue names
#define changelimit 5         // Number of changes to buffer before forcing a merge
#define textlimit 256         // Max length for text content in a change message
#define ringbuff_size 64      // Size of the incoming message ring buffer

using namespace std;


// Holds information about a single user
struct User {
    bool active;              // Flag to see if this user slot is currently in use
    char id[namelen];       // The user's unique identifier
    char mq_name[namelen];  // The name of the user's private message queue
};


// This is the structure that will be placed in shared memory
struct SharedMem {
    User users[maxuser];      // The array of user slots
};


// Internal C++ struct to hold details about a text change
struct changeinfo {
    string type;          // Type of change (e.g., "insert", "delete", "replace")
    int line;             // Line number affected
    int col_start = 0;    // Starting column for the change
    int col_end = 0;      // Ending column (for replace/delete)
    string old_txt;       // The text that was replaced or deleted
    string new_txt;       // The new text that was inserted
    long time;            // Timestamp for conflict resolution
    string user;          // User who made the change
};

// The C-style struct for sending change info over a message queue (no std::string)
struct msgupdate {
    char type[32];
    int line;
    int col_start;
    int col_end;
    char old_txt[textlimit];
    char new_txt[textlimit];
    long time;
    char user[namelen];
};

// Helper define for the exact size of our message queue messages
#define MSG_SIZE sizeof(msgupdate)


SharedMem* sharedMem = nullptr;     // Pointer to the shared memory segment
string userId, fileName, mqName;  // This client's user ID, file, and message queue name
mqd_t myQueue;                    // Message queue descriptor for this client
pthread_t listenThread;           // The thread ID for the message queue listener
volatile bool active = true;      // Global flag to signal threads to exit


vector<changeinfo> localops;    // Buffer for changes made by this user (local)
vector<changeinfo> recvops;     // Buffer for changes received from other users

vector<string> logmessage;   // A temporary queue for log messages to be displayed


// A lock-free ring buffer for messages from the listener thread
msgupdate ringbuffer[ringbuff_size];

// Atomic index where the listener thread writes *to*
std::atomic<size_t> writeindex{0};

// Atomic index where the main thread reads *from*
std::atomic<size_t> readindex{0};






// Gets the last modification time of a file
time_t getFileTime(const string& f) {
    struct stat s;
    if (stat(f.c_str(), &s) != 0) return 0; // Return 0 if file doesn't exist
    return s.st_mtime;
}

// Reads the entire file into a vector of strings (one per line)
vector<string> readFile(const string& f) {
    ifstream in(f);
    vector<string> lines;
    string line;
    while (getline(in, line)) lines.push_back(line);
    return lines;
}

// Writes the vector of strings back to this user's file
void writeDocToFile(const vector<string>& docLines) {
    ofstream out(fileName);
    if (!out.is_open()) {
        cerr << "Error: Could not open file for writing: " << fileName << endl;
        return;
    }
    // Write each line followed by a newline
    for (const auto& line : docLines) {
        out << line << "\n";
    }
    out.close();
}


// Creates a default file with some content if it doesn't already exist
void makefile(const string& f) {
    if (getFileTime(f)) return; // File already exists, do nothing
    ofstream out(f);
    out.close();
}


// Attaches to or creates the System V shared memory segment
void createshm() {
    // Get a shared memory ID
    int id = shmget(shm_key, sizeof(SharedMem), IPC_CREAT | 0666);
    if (id < 0) { perror("shmget"); exit(1); }
    // Attach the segment to our address space
    sharedMem = (SharedMem*)shmat(id, NULL, 0);
    if (sharedMem == (void*)-1) { perror("shmat"); exit(1); }
}

// Finds an empty slot in shared memory and registers this user
void register_user(const string& id, const string& q) {
    int idx = 0;
    while (idx < maxuser) {
        if (!sharedMem->users[idx].active) { // Found a free slot
            sharedMem->users[idx].active = true;
            strncpy(sharedMem->users[idx].id, id.c_str(), namelen);
            strncpy(sharedMem->users[idx].mq_name, q.c_str(), namelen);
            cout << "Registered as " << id << endl;
            return;
        }
        idx++;
    }
    // No free slots
    cerr << "Too many users!\n";
    exit(1);
}


// Sets up this user's private POSIX message queue for receiving updates
void initQueue() {

    mq_unlink(mqName.c_str()); // Clean up any old queue with this name
    struct mq_attr attr{};
    attr.mq_maxmsg = 10;        // Max 10 messages in queue
    attr.mq_msgsize = MSG_SIZE; // Max size of each message


    // Create the queue in read-only mode
    myQueue = mq_open(mqName.c_str(), O_CREAT | O_RDONLY, 0644, &attr);

    if (myQueue == (mqd_t)-1) { perror("mq_open"); exit(1); }
    cout << "Queue ready: " << mqName << endl;
}

// Marks this user as inactive in the shared memory upon exit
void unregisterUser() {
    int k = 0;
    while (k < maxuser) {
        // Find our entry in the shared memory
        if (sharedMem->users[k].active && strcmp(sharedMem->users[k].id, userId.c_str()) == 0) {
            sharedMem->users[k].active = false; // Mark as inactive
            cout << "Unregistered " << userId << endl;
            return;
        }
        k++;
    }
}

// Gets a list of all *active* users from shared memory
vector<User> alluser() {
    vector<User> res;
    int j = 0;
    while (j < maxuser) {
        if (sharedMem->users[j].active) // Only add active users
            res.push_back(sharedMem->users[j]);
        j++;
    }
    return res;
}

// Gets just the names of all *active* users
vector<string> allusernames() {
    vector<string> names;
    int p = 0;
    while (p < maxuser) {
        if (sharedMem->users[p].active)
            names.push_back(sharedMem->users[p].id);
        p++;
    }
    return names;
}



// Converts the C++ `changeinfo` (with strings) to the C-style `msgupdate` (with char arrays) for IPC
void packMsg(const changeinfo& src, msgupdate& dest) {
    memset(&dest, 0, sizeof(dest)); // Clear the destination struct
    strncpy(dest.type, src.type.c_str(), 31);
    dest.line = src.line;
    dest.col_start = src.col_start;
    dest.col_end = src.col_end;
    strncpy(dest.old_txt, src.old_txt.c_str(), textlimit - 1);
    strncpy(dest.new_txt, src.new_txt.c_str(), textlimit - 1);
    dest.time = src.time;
    strncpy(dest.user, src.user.c_str(), namelen - 1);
}

// Converts the C-style `msgupdate` (from IPC) back into the C++ `changeinfo`
void unpackMsg(const msgupdate& src, changeinfo& dest) {
    dest.type = src.type;
    dest.line = src.line;
    dest.col_start = src.col_start;
    dest.col_end = src.col_end;
    dest.old_txt = src.old_txt;
    dest.new_txt = src.new_txt;
    dest.time = src.time;
    dest.user = src.user;
}



// The background thread's main function. It just listens for messages.
void* listener(void* arg) {
    char buff[MSG_SIZE]; // A buffer to receive the raw message
    msgupdate* mptr = (msgupdate*)buff;
    ssize_t got;

    while (active) { // Loop as long as the main program is running
        // Block here until a message arrives
        got = mq_receive(myQueue, buff, MSG_SIZE, NULL);

        if (!active) break; // Exit immediately if program is shutting down
        
        if (got == MSG_SIZE) { // Successfully received a message
            // --- This is the producer side of the ring buffer ---
            size_t widx = writeindex.load(std::memory_order_relaxed);
            size_t nxt = (widx + 1) % ringbuff_size; // Calculate next write index

            // Check if the buffer is full
            if (nxt == readindex.load(std::memory_order_acquire)) {
                cerr << "!!! [Listener] Ring buffer full, msg dropped !!!" << endl;
                continue;
            }

            // Copy the message into the buffer
            memcpy(&ringbuffer[widx], mptr, MSG_SIZE);
            // Publish the new write index
            writeindex.store(nxt, std::memory_order_release);

        } else if (got < 0) {
            if (active) {
                // An error occurred, but we'll ignore it unless shutting down
            }
        }
    }
    return NULL;
}


// Compares the old file content with the new content to find the differences (changes)
vector<changeinfo> getChanges(const vector<string>& oldFile,
                          const vector<string>& newFile,
                          const string& uid) {
    vector<changeinfo> chgs;
    size_t bigN = max(oldFile.size(), newFile.size()); // Get largest line count
    size_t t = 0;

    while (t < bigN) { // Iterate through all possible lines
        changeinfo up;
        up.line = t;
        up.user = uid;
        up.time = time(NULL);

        if (t >= oldFile.size()) {
            // This line was added
            up.type = "insert";
            up.col_start = up.col_end = 0;
            up.old_txt = "";
            up.new_txt = newFile[t];
            chgs.push_back(up);

        } else if (t >= newFile.size()) {
            // This line was deleted
            up.type = "delete";
            up.col_start = up.col_end = 0;
            up.old_txt = oldFile[t];
            up.new_txt = "";
            chgs.push_back(up);

        } else if (oldFile[t] != newFile[t]) {
            // This line was modified
            const string &aa = oldFile[t], &bb = newFile[t];
            int st = 0;

            // Find the first differing character from the start
            while (st < (int)aa.size() && st < (int)bb.size() && aa[st] == bb[st]) {
                st++;
            }

            // Find the first differing character from the end
            int aEnd = aa.size() - 1, bEnd = bb.size() - 1;
            while (aEnd >= st && bEnd >= st && aa[aEnd] == bb[bEnd]) {
                aEnd--;
                bEnd--;
            }

            // The change is between st and aEnd (for old) and st and bEnd (for new)
            up.type = "replace";
            up.col_start = st;
            up.col_end = aEnd + 1;
            up.old_txt = aa.substr(st, aEnd - st + 1);
            up.new_txt = bb.substr(st, bEnd - st + 1);
            chgs.push_back(up);
        }

        t++;
    }

    return chgs; // Return the list of all found changes
}





// Clears the screen and redraws the entire UI (document, user list, logs)
void showDoc(const vector<string>& lines, const vector<string>& users, time_t t) {
    system("clear");
    cout << "--- " << userId << " Editor ---\nFile: " << fileName << "\n";
    
    // Format the timestamp
    char buff[64];
    strftime(buff, sizeof(buff), "%Y-%m-%d %H:%M:%S", localtime(&t));
    cout << "Updated: " << buff << "\n-----------------------\n";

    // Print the document lines with line numbers
    size_t x = 0;
    while (x < lines.size()) {
        cout << x << ": " << lines[x] << "\n";
        x++;
    }

    // Print the list of active users
    cout << "-----------------------\nUsers: ";
    size_t y = 0;
  	while (y < users.size()) {
        cout << users[y] << (y == users.size() - 1 ? "" : ", ");
        y++;
    }
    
    int locCnt = localops.size();
    int recCnt = recvops.size();
    vector<string> logs;
    
    // Show how many operations are buffered
    cout << "\nOps Buffered (Local + Recv): " << (locCnt + recCnt)
         << "/" << changelimit << endl;

    cout << "--- Activity Log ---" << endl;

    // Get the logs from the global queue and clear it
    logs = logmessage;
    logmessage.clear();

    // Print all log messages
    size_t m = 0;
    while (m < logs.size()) {
        cout << logs[m] << endl;
        m++;
    }
}

// Sends a list of changes to all *other* active users via their message queues
 void broadcastOps(const vector<changeinfo>& opsToSend) {
    vector<User> usrList = alluser(); // Get all active users
    
    cout << "[Broadcast] Sending " << opsToSend.size() << " op(s) to " 
         << (usrList.size() - 1) << " other user(s)..." << endl;

    size_t i = 0;
    while (i < usrList.size()) {
        User &cur = usrList[i];
        if (cur.id == userId) { // Don't send to ourselves
            i++;
            continue;
        }

        mqd_t qh = (mqd_t)-1;
        int tries = 5; // Number of retries to open the queue

        
        while (tries > 0) {
            // Open the *other* user's queue in write-only mode
            qh = mq_open(cur.mq_name, O_WRONLY);
            if (qh != (mqd_t)-1) {
                break; // Success
            }

            // If queue doesn't exist, maybe the user is still starting up. Wait and retry.
            if (errno == ENOENT) {
                cout << "[Broadcast] waiting for queue " << cur.mq_name << " ..." << endl;
                usleep(100000); // 100ms
                tries--;
            } else {
                break; // Different error, don't retry
            }
        }

        if (qh == (mqd_t)-1) { // Failed to open the queue
            cerr << "!!! [Broadcast Error] can't open queue for " << cur.id 
                 << " (" << cur.mq_name << ") !!!" << endl;
            perror("  > mq_open fail info");
            i++;
            continue;
        }

        // Send every operation in the list
        size_t j = 0;
        while (j < opsToSend.size()) {
            msgupdate mu;
            packMsg(opsToSend[j], mu); // Pack it into C-style struct
            if (mq_send(qh, (const char*)&mu, MSG_SIZE, 0) == -1) {
                cerr << "!!! [Broadcast Error] send fail to " << cur.id << endl;
                perror("  > mq_send fail info");
            }
            j++;
        }

        mq_close(qh); // Close the queue for this user
        i++;
    }
}

// Helper function to check if two changes on the same line conflict (i.e., their columns overlap)
bool rangesOverlap(const changeinfo& a, const changeinfo& b) {
    int as = a.col_start;
    int ae = a.col_end;
    int bs = b.col_start;
    int be = b.col_end;

    // Case 1: Both are simple insertions at a point (e.g., col_start == col_end)
    if (as == ae && bs == be) {
        return as == bs; // Overlap only if at the same column
   }

    // Case 2: 'a' is an insertion, 'b' is a range (replace/delete)
    if (as == ae && bs < be) {
        return (bs <= as && as < be); // Overlaps if 'a' is *inside* 'b' (exclusive end)
    }

    // Case 3: 'b' is an insertion, 'a' is a range
    if (bs == be && as < ae) {
        return (as <= bs && bs < ae); // Overlaps if 'b' is *inside* 'a'
    }

    // Case 4: Both are ranges
    return max(as, bs) < min(ae, be); // Standard range overlap check
}


 
// Conflict resolution logic: determines which of two conflicting updates should "win"
bool updateWins(const changeinfo& a, const changeinfo& b) {
    // Later timestamp wins
    if (a.time > b.time) {
        return true;
    }
    if (a.time < b.time) {
        return false;
    }
    // If timestamps are identical, break tie with user ID (alphabetical)
    return a.user < b.user;
}


// Merges local and received ops, finds conflicts, and returns a final list of ops to apply
vector<changeinfo> resolveConflicts() {
    vector<changeinfo> all;
    all = localops; // Copy all local ops
    all.insert(all.end(), recvops.begin(), recvops.end()); // Add all received ops
    localops.clear(); // Clear the global buffers
    recvops.clear();

    if (all.empty()) return all;

    // Pass 1: Find and mark conflicts (N^2 check)
    size_t i = 0;
    while (i < all.size()) {
        changeinfo &A = all[i];
        if (A.type == "discarded") { i++; continue; } // Already lost a conflict

        size_t j = i + 1;
        while (j < all.size()) {
            changeinfo &B = all[j];
            if (B.type == "discarded") { j++; continue; }

            // This check is to prevent an op from conflicting with itself if it was
            // received back by the sender (e.g., in a different scenario).
            // Here, it mostly prevents N^2 comparison on identical ops.
            if (A.user == B.user && A.time == B.time) {
                j++;
                continue;
            }

            // Check for conflict: same line and overlapping column range
            if (A.line == B.line && rangesOverlap(A, B)) {
                if (updateWins(A, B))
                    B.type = "discarded"; // B loses
                else {
                    A.type = "discarded"; // A loses
                    break; // A is discarded, so stop checking B against it
                }
            }
            j++;
        }
        i++;
    }

    // Pass 2: Create a new list containing only the "winning" ops
    vector<changeinfo> finals;
    size_t k = 0;
    while (k < all.size()) {
        if (all[k].type != "discarded")
            finals.push_back(all[k]);
        k++;
    }

    // Pass 3: Sort the final list to apply changes in a stable order
    sort(finals.begin(), finals.end(), [](const changeinfo &a, const changeinfo &b) {
        int pa, pb; // Priority

        // Give priority: 0=delete, 1=replace, 2=insert
        if (a.type == "delete") pa = 0;
        else if (a.type == "replace" && !a.old_txt.empty()) pa = 1;
        else pa = 2; // "insert" or "replace-as-insert"

        if (b.type == "delete") pb = 0;
        else if (b.type == "replace" && !b.old_txt.empty()) pb = 1;
        else pb = 2;

        if (pa != pb) return pa < pb; // Apply deletes, then replaces, then inserts

        // If same type, sort by line
        if (a.line != b.line) {
            if (pa == 2) return a.line < b.line; // Inserts: apply from top-to-bottom
            else return a.line > b.line; // Deletes/Replaces: apply from bottom-to-top
        }

        // If same line, sort by column
        if (pa == 2) return a.col_start < b.col_start; // Inserts: apply left-to-right
        else return a.col_start > b.col_start; // Deletes/Replaces: apply right-to-left
    });

    return finals;
}



// Applies a sorted list of changes to the in-memory document (the vector of strings)
void applyUpdates(vector<string>& docLines, const vector<changeinfo>& opsToApply) {
    size_t idx = 0;
    while (idx < opsToApply.size()) {
        const auto &u = opsToApply[idx];
        try {
            if (u.type == "delete") {
                if (u.line < (int)docLines.size()) {
                    docLines.erase(docLines.begin() + u.line); // Remove the line
                }
            } 
            else if (u.type == "insert") {
                if (u.line <= (int)docLines.size()) {
                    docLines.insert(docLines.begin() + u.line, u.new_txt); // Add the line
                }
            }
            else if (u.type == "replace") {
                if (u.line < (int)docLines.size()) { // Check line is valid
                    if (u.old_txt.empty()) {
                        // This is an insert-within-a-line
                        docLines[u.line].insert(u.col_start, u.new_txt);
                    } else {
                        // This is a true replace-within-a-line
                        docLines[u.line].replace(u.col_start, u.old_txt.length(), u.new_txt);
                    }
              	}
            }
        } catch (const std::exception &err) {
          	// Catch errors if an op is invalid (e.g., bad index)
            cerr << "Warn: can't apply op at line " << u.line << ". " << err.what() << endl;
        }
        idx++;
    }
}




// Graceful shutdown function, called by `atexit`
void cleanup() {
    if (!active) return; // Already cleaned up
    active = false;     // Signal all threads to stop
    
    // Kill the listener thread
    pthread_cancel(listenThread);
    pthread_join(listenThread, NULL);
    
    unregisterUser(); // Remove from shared memory
    
    // Close and remove the message queue
    mq_close(myQueue);
    mq_unlink(mqName.c_str());
    
    if (sharedMem) shmdt(sharedMem); // Detach from shared memory
}

// Signal handler for SIGINT (Ctrl+C)
void signalExit(int) {
    cout << "\nShutting down...\n";
    exit(0); // This will trigger the `atexit(cleanup)` function
}


// The main entry point for the client application
int main(int argc, char* argv[]) {
    if (argc != 2) { // Must provide a user ID
        cerr << "Usage: " << argv[0] << " <user_id>\n";
        return 1;
    }

    // Set up global names based on the user ID
    userId = argv[1];
    fileName = userId + "_doc.txt"; // Each user edits their own "copy"
    mqName = "/mq_" + userId;

    // --- Initialization ---
    makefile(fileName);        // Create the file if it's missing
    createshm();               // Connect to shared memory
    initQueue();               // Create our message queue
    register_user(userId, mqName); // Announce our presence in shared memory

    // --- Set up graceful exit ---
  	signal(SIGINT, signalExit); // Catch Ctrl+C
  	atexit(cleanup);            // Register cleanup function for normal exit

  	// --- Start the background listener thread ---
  	if (pthread_create(&listenThread, NULL, listener, NULL) != 0) {
  	    cerr << "Error: can't start listener thread!" << endl;
        return 1;
    }

    // --- Load initial state ---
    vector<string> doc = readFile(fileName); // Load the doc into memory
    vector<string> displaydoc = doc;
    vector<string> lastFile = doc;           // This is our "base" version
    time_t lastT = getFileTime(fileName);    // Timestamp of the base version
  	vector<string> usr = allusernames();     // Get current user list

  	showDoc(displaydoc, usr, lastT); // Initial screen render
  	cout << "Monitoring...\n";

  	// --- Main Event Loop ---
  	while (active) {
        usleep(200000); // Poll every 200ms

        bool chg = false;      // Flag if anything changed (for screen redraw)
        bool didMerge = false; // Flag if we just did a merge
        vector<changeinfo> foundOps; // To store ops from a *local* file change

        // 1. Check for local file changes (by polling timestamp)
        time_t now = getFileTime(fileName);
        if (now > lastT) {
            auto curFile = readFile(fileName); // Read the modified file
            displaydoc = curFile;
            // Find what changed between our last-known-good state and the new file
            foundOps = getChanges(lastFile, curFile, userId);

            if (!foundOps.empty()) {
                // Add these new local ops to our buffer
                size_t i = 0;
                while (i < foundOps.size()) {
                    localops.push_back(foundOps[i]);
                    i++;
                }

                broadcastOps(foundOps); // Send these changes to everyone else
                lastFile = curFile;     // The new file is now our "base"
              	lastT = now;
              	chg = true;
            }
      	}

      	// 2. Check if the user list has changed
      	auto curUsr = allusernames();
      	if (curUsr.size() != usr.size()) {
          	usr = curUsr;
          	chg = true; // Need to redraw to show new user list
    	}

    	  // 3. Check for received messages from the ring buffer
      	// --- This is the consumer side of the ring buffer ---
      	size_t r = readindex.load(std::memory_order_relaxed); // Get current read index
      	size_t w = writeindex.load(std::memory_order_acquire); // Get current write index

      	if (r != w) chg = true; // There are new messages

    	  // Process all new messages
    	  while (r != w) {
    	      msgupdate msg;
          	memcpy(&msg, &ringbuffer[r], MSG_SIZE); // Copy from buffer

          	changeinfo u;
          	unpackMsg(msg, u); // Convert from C-style to C++ struct

          	recvops.push_back(u); // Add to the received operations buffer

          	// Create a log message for display
          	string log = "[Msg] From " + u.user +
                      	" (L" + to_string(u.line) + ", C" +
                      	to_string(u.col_start) + "-" + to_string(u.col_end) + ") " +
                      	"\"" + u.old_txt + "\" -> \"" + u.new_txt + "\"";

          	logmessage.push_back(log); // Add to log queue

    	      r = (r + 1) % ringbuff_size; // Move read index forward
    	  }

  	  	readindex.store(r, std::memory_order_release); // Publish new read index

  	  	// 4. Check if it's time to merge changes
  	  	bool doMerge = false;
  	  	int totalOps = localops.size() + recvops.size();
  	  	if (totalOps >= changelimit) doMerge = true; // Merge if buffer is full

  	  	// (This simple logic could be improved, e.g., merge after a period of no activity)
  	  	if (doMerge) {
  	      	// Run the conflict resolution
  	      	vector<changeinfo> ops = resolveConflicts();

  	      	if (!ops.empty()) {
    	      	  	// Apply the winning changes to our in-memory document
    	      	  	applyUpdates(doc, ops);
    	      	  	// Write the merged result back to the file
    	      	  	writeDocToFile(doc);
                    displaydoc = doc;
    	      	  	// This new file state is our "base"
    	      	  	lastFile = doc;
    	      	  	lastT = getFileTime(fileName);
    	      	  	didMerge = true;
          	}

          	chg = true;
    	  	}

    	  	// 5. Redraw the screen if anything changed
  	  	if (chg) {
  	      	showDoc(displaydoc, usr, lastT);

  	      	// Print a summary of *local* changes that were just detected
  	      	if (!foundOps.empty()) {
  	      	  	cout << "Change detected. " << foundOps.size()
          	    	     << " op(s) buffered and sent:\n";

      	      	size_t p = 0;
          	  	while (p < foundOps.size()) {
      	      	  	const auto &op = foundOps[p];
          	    	  	cout << "  - L" << op.line << ", C" << op.col_start << "-"
      	      	  	     << op.col_end << " \"" << op.old_txt << "\" -> \""
      	      	  	     << op.new_txt << "\"\n";
          	  	  	p++;
          	  	}
          	}

  	      	if (didMerge)
  	      	  	cout << "Merge done (buffers cleared). Monitoring...\n";
    	    	else
    	    	  	cout << "Monitoring...\n";
    	  	}
  	}

  	return 0; // Exit will trigger cleanup()
}