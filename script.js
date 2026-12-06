let currentEditType = "";
let currentTimestamp = "";
let currentSuspension = "";
let selectedMachine = "";


/* --------------------
INDEXEDDB DATA LAYER
-------------------- */

const DB_NAME = "ihsLogger";

const DB_VERSION = 3;

const MAX_AUDIT_LOGS = 5000;

const SNAPSHOT_STORE = "snapshots";

const MASTERLIST_STORE = "suspensionMasterlist";

const MAX_SNAPSHOTS = 8;

const SNAPSHOT_MAX_BYTES =
2 * 1024 * 1024 * 1024;

const SNAPSHOT_STALE_HOURS = 12;

const DATA_STORES = [
    "allocations",
    "allocationHistory",
    "pullouts",
    "auditLog"
];

const STORE_INDEXES = {
    allocations: ["suspensionKey"],
    allocationHistory: ["suspensionKey"],
    pullouts: ["suspensionKey", "shiftKey"],
    auditLog: []
};

let database = null;

function openDatabase(){

    if(database){
        return Promise.resolve(database);
    }

    return new Promise((resolve,reject)=>{

        if(
            typeof indexedDB === "undefined"
        ){
            reject(
                new Error("IndexedDB is not available in this browser context.")
            );

            return;
        }

        const request =
        indexedDB.open(
            DB_NAME,
            DB_VERSION
        );

        request.onupgradeneeded = function(event){

            const db =
            event.target.result;

            DATA_STORES.forEach(name=>{

                if(
                    db.objectStoreNames.contains(
                        name
                    )
                ){
                    return;
                }

                const store =
                db.createObjectStore(
                    name,
                    {
                        keyPath: "id",
                        autoIncrement: true
                    }
                );

                STORE_INDEXES[name].forEach(field=>{

                    store.createIndex(
                        "by_" + field,
                        field,
                        { unique: false }
                    );

                });

            });

            if(
                !db.objectStoreNames.contains(
                    SNAPSHOT_STORE
                )
            ){

                const snapshotStore =
                db.createObjectStore(
                    SNAPSHOT_STORE,
                    {
                        keyPath: "id",
                        autoIncrement: true
                    }
                );

                snapshotStore.createIndex(
                    "by_createdAt",
                    "createdAt",
                    { unique: false }
                );

            }

            if(!db.objectStoreNames.contains(MASTERLIST_STORE)){

                const masterlistStore = db.createObjectStore(
                    MASTERLIST_STORE,
                    { keyPath: ["machine", "suspension"] }
                );

                masterlistStore.createIndex("by_machine", "machine");
                masterlistStore.createIndex("by_suspension", "suspension");

            }

        };

        request.onsuccess = function(event){

            database =
            event.target.result;

            database.onversionchange =
            function(){

                database.close();

                database = null;

                location.reload();

            };

            resolve(
                database
            );

        };

        request.onblocked = function(){

            showToast(
                "Database upgrade blocked. Close other tabs of this app, then reload.",
                "error"
            );

        };

        request.onerror = function(){

            reject(
                request.error
            );

        };

    });

}

function normalizeRecord(storeName, item){

    let record =
    Object.assign({}, item);

    if(
        Object.prototype.hasOwnProperty.call(
            record,
            "suspension"
        )
    ){

        record.suspensionKey =
        String(
            record.suspension || ""
        ).toUpperCase();

    }

    if(
        record.shiftKey === undefined
    ){
        delete record.shiftKey;
    }

    return record;

}

function dbGetAll(storeName){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const request =
            db.transaction(
                storeName,
                "readonly"
            )
            .objectStore(storeName)
            .getAll();

            request.onsuccess =
            () => resolve(request.result || []);

            request.onerror =
            () => reject(request.error);

        })
    );

}

function dbCount(storeName){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const request =
            db.transaction(
                storeName,
                "readonly"
            )
            .objectStore(storeName)
            .count();

            request.onsuccess =
            () => resolve(request.result);

            request.onerror =
            () => reject(request.error);

        })
    );

}

function dbGetOne(storeName, id){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const request =
            db.transaction(
                storeName,
                "readonly"
            )
            .objectStore(storeName)
            .get(id);

            request.onsuccess =
            () => resolve(request.result || null);

            request.onerror =
            () => reject(request.error);

        })
    );

}

function dbAddOne(storeName, record){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const transaction =
            db.transaction(
                storeName,
                "readwrite"
            );

            const request =
            transaction
            .objectStore(storeName)
            .put(record);

            transaction.oncomplete =
            () => resolve(request.result);

            transaction.onerror =
            () => reject(transaction.error);

            transaction.onabort =
            () => reject(transaction.error);

        })
    );

}

function dbDeleteOne(storeName, id){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const transaction =
            db.transaction(
                storeName,
                "readwrite"
            );

            transaction
            .objectStore(storeName)
            .delete(id);

            transaction.oncomplete =
            () => resolve(true);

            transaction.onerror =
            () => reject(transaction.error);

            transaction.onabort =
            () => reject(transaction.error);

        })
    );

}

function readAllStoresAtomic(){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const storeNames = [...DATA_STORES, MASTERLIST_STORE];

            const transaction =
            db.transaction(
                storeNames,
                "readonly"
            );

            const result = {};

            storeNames.forEach(name=>{

                const request =
                transaction
                .objectStore(name)
                .getAll();

                request.onsuccess =
                () => { result[name] = request.result || []; };

            });

            transaction.oncomplete =
            () => resolve(result);

            transaction.onerror =
            () => reject(transaction.error);

            transaction.onabort =
            () => reject(transaction.error);
        })
    );

}

function dbReplaceAll(storeName, items){

    const records =
    (items || []).map(
        item => normalizeRecord(storeName, item)
    );

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const transaction =
            db.transaction(
                storeName,
                "readwrite"
            );

            const store =
            transaction.objectStore(storeName);

            store.clear();

            records.forEach(record=>{
                store.put(record);
            });

            transaction.oncomplete =
            () => resolve(records.length);

            transaction.onerror =
            () => reject(transaction.error);

            transaction.onabort =
            () => reject(transaction.error);

        })
    );

}

function dbAddAll(storeName, items){

    const records =
    (items || []).map(
        item => normalizeRecord(storeName, item)
    );

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const transaction =
            db.transaction(
                storeName,
                "readwrite"
            );

            const store =
            transaction.objectStore(storeName);

            records.forEach(record=>{
                store.put(record);
            });

            transaction.oncomplete =
            () => resolve(records.length);

            transaction.onerror =
            () => reject(transaction.error);

        })
    );

}

function dbDeleteByIds(storeName, ids){

    const targets =
    (ids || []).filter(
        id => id !== undefined && id !== null
    );

    if(targets.length === 0){
        return Promise.resolve(0);
    }

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const transaction =
            db.transaction(
                storeName,
                "readwrite"
            );

            const store =
            transaction.objectStore(storeName);

            targets.forEach(id=>{
                store.delete(id);
            });

            transaction.oncomplete =
            () => resolve(targets.length);

            transaction.onerror =
            () => reject(transaction.error);

        })
    );

}

function dbGetByIndex(storeName, field, value){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const request =
            db.transaction(
                storeName,
                "readonly"
            )
            .objectStore(storeName)
            .index("by_" + field)
            .getAll(value);

            request.onsuccess =
            () => resolve(request.result || []);

            request.onerror =
            () => reject(request.error);

        })
    );

}

function dbGetAllKeys(storeName){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const request =
            db.transaction(
                storeName,
                "readonly"
            )
            .objectStore(storeName)
            .getAllKeys();

            request.onsuccess =
            () => resolve(request.result || []);

            request.onerror =
            () => reject(request.error);

        })
    );

}

function dbClear(storeName){

    return dbReplaceAll(
        storeName,
        []
    );

}

function stripInternalFields(list){

    return (list || []).map(item=>{

        let record =
        Object.assign({}, item);

        delete record.id;
        delete record.suspensionKey;

        return record;

    });

}

function getLegacyArray(key){

    return JSON.parse(
        localStorage.getItem(key) || "[]"
    );

}

async function migrateFromLocalStorage(){

    if(
        localStorage.getItem("idbMigrated") === "1"
    ){
        return false;
    }

    let migrated = false;

    for(const storeName of DATA_STORES){

        let items =
        getLegacyArray(storeName);

        if(items.length === 0){
            continue;
        }

        if(
            await dbCount(storeName) > 0
        ){
            continue;
        }

        if(storeName === "auditLog"){
            items = items.slice().reverse();
        }

        if(storeName === "allocations"){
            items = dedupeBySuspension(items);
        }

        await dbAddAll(storeName, items);

        migrated = true;

    }

    localStorage.setItem("idbMigrated", "1");

    return migrated;

}

function dedupeBySuspension(items){

    const seen = new Set();

    return items.filter(item=>{

        const key =
        String(item.suspension || "").toUpperCase();

        if(seen.has(key)){
            return false;
        }

        seen.add(key);

        return true;

    });

}

/* --------------------
DATA ACCESS
-------------------- */

function getAllocations(){
    return dbGetAll("allocations");
}

function saveAllocations(data){
    return dbReplaceAll("allocations", data);
}

function getAllocationHistory(){
    return dbGetAll("allocationHistory");
}

function saveAllocationHistory(data){
    return dbReplaceAll("allocationHistory", data);
}

function getPullouts(){
    return dbGetAll("pullouts");
}

function savePullouts(data){
    return dbReplaceAll("pullouts", data);
}

function getAuditLog(){
    return dbGetAll("auditLog");
}

function saveAuditLog(data){
    return dbReplaceAll("auditLog", data);
}

/* --------------------
TAB SWITCH
-------------------- */

function showTab(event,id){

    document
    .querySelectorAll(".tab")
    .forEach(t=>{
        t.classList.remove("active")
    });

    document
    .querySelectorAll(".tabs button")
    .forEach(b=>{
        b.classList.remove("activeTab")
    });

    document
    .getElementById(id)
    .classList.add("active");

    event.target.classList.add(
        "activeTab"
    );

    if(id === "adminTab"){

        loadSnapshots();
        loadMasterlist();

    }

}

/* --------------------
MACHINE HELPERS
-------------------- */

function getDirection(code){

    const first =
    code
    .trim()
    .charAt(0)
    .toUpperCase();

    if(
        first >= "A" &&
        first <= "M"
    ){
        return "UP";
    }

    return "DN";

}

function getMachineChannel(machine){

    if(
        getMachinesUP().includes(machine)
    ){
        return "UP";
    }

    if(
        getMachinesDN().includes(machine)
    ){
        return "DN";
    }

    return "";

}

function getMachinesUP(){

    return getLegacyArray("machinesUP");

}

function getMachinesDN(){

    return getLegacyArray("machinesDN");

}

async function validateMasterlist(machine, suspensions){
    const entries =
        await dbGetByIndex(
            MASTERLIST_STORE,
            "machine",
            machine
        );

        const allEntries =
await dbGetAll(MASTERLIST_STORE);

const ownedByOtherMachine =
suspensions.filter(suspension => {

    const owner = allEntries.find(
        item => item.suspension === suspension
    );

    return owner && owner.machine !== machine;
});

if(ownedByOtherMachine.length){

    const details = ownedByOtherMachine.map(suspension => {

        const owner = allEntries.find(
            item => item.suspension === suspension
        );

        return suspension + " (" + owner.machine + ")";
    });

    showToast(
        "Suspension belongs to another machine:\n\n" +
        details.join("\n"),
        "error"
    );

    return false;
}
// Machine has no approved masterlist
if(entries.length === 0){
    return true;
}
    const approved =
        new Set(
            entries.map(
                item => item.suspension
            )
        );

    const rejected =
        suspensions.filter(
            item =>
                !approved.has(
                    item.trim().toUpperCase()
                )
        );

    if(rejected.length){
        showToast(
            "Not approved for machine " +
            machine +
            ":\n\n" +
            rejected.join("\n"),
            "error"
        );
        return false;
    }

    return true;
}

async function loadMasterlist(){

    const machine = document.getElementById("masterlistMachine").value;
    const search = document.getElementById("masterlistSearch").value.trim().toUpperCase();
    const entries = await dbGetAll(MASTERLIST_STORE);

    if(
        machine !== document.getElementById("masterlistMachine").value ||
        search !== document.getElementById("masterlistSearch").value.trim().toUpperCase()
    ){
        return;
    }

    const filtered = entries.filter(item=>
        item.machine === machine && item.suspension.includes(search)
    ).sort((a,b)=>a.suspension.localeCompare(b.suspension));
    const body = document.querySelector("#masterlistTable tbody");
    body.replaceChildren();

    document.getElementById("masterlistSummary").textContent =
        filtered.length + " shown for " + (machine || "no selected machine") +
        " | " + entries.length + " approved pair(s) in total.";

    if(filtered.length === 0){
        const cell = body.insertRow().insertCell();
        cell.colSpan = 4;
        cell.textContent = "No matching approved suspensions. Add entries before allocating or pulling out.";
        return;
    }

    filtered.forEach(entry=>{
        const row = body.insertRow();
            const checkboxCell = row.insertCell();

        checkboxCell.innerHTML = `
        <input
            type="checkbox"
            class="masterlistCheckbox"
            data-machine="${entry.machine}"
            data-suspension="${entry.suspension}">
        `;

        row.insertCell().textContent = entry.machine;
        row.insertCell().textContent = entry.suspension;

        const button = document.createElement("button");
        button.className = "btn deleteBtn";
        button.textContent = "Remove";
        button.onclick = () => removeMasterlistEntry(
            entry.machine,
            entry.suspension
        );

        row.insertCell().appendChild(button);
    });

}

async function addMasterlistEntries(){

    if(prompt("Enter Admin Password") !== getAdminPassword()){
        showToast("Unauthorized.", "error");
        return;
    }

    const machine = document.getElementById("masterlistMachine").value;
    const channel = getMachineChannel(machine);
    const suspensions = [...new Set(
        document.getElementById("masterlistSuspensions").value
        .split(/\r?\n/).map(item=>item.trim().toUpperCase()).filter(Boolean)
    )];

    if(!channel || suspensions.length === 0){
        showToast("Select a registered machine and enter suspension numbers.", "error");
        return;
    }

    const mismatched = suspensions.filter(item=>getDirection(item) !== channel);
    if(mismatched.length){
        showToast("Channel mismatch for " + machine + ":\n\n" + mismatched.join("\n"), "error");
        return;
    }

    try{
        const existing = await dbGetByIndex(MASTERLIST_STORE, "machine", machine);
        const allEntries = await dbGetAll(MASTERLIST_STORE);

        const alreadyAssigned = suspensions.filter(suspension =>
            allEntries.some(item =>
                item.suspension === suspension &&
                item.machine !== machine
            )
        );

        if(alreadyAssigned.length){
            showToast(
                "Already assigned to another machine:\n\n" +
                alreadyAssigned.join("\n"),
                "error"
            );
            return;
        }
        const allMasterlistEntries = await dbGetAll(MASTERLIST_STORE);



    if(alreadyAssigned.length){
        const locations = alreadyAssigned.map(suspension=>{
            const existingEntry = allMasterlistEntries.find(
                item => item.suspension === suspension
            );
            return suspension + " (" + existingEntry.machine + ")";
        });

        showToast(
            "Suspension already exists in another masterlist:\n\n" +
            locations.join("\n"),
            "error"
        );
        return;
    }


        const approved = new Set(existing.map(item=>item.suspension));
        const additions = suspensions.filter(item=>!approved.has(item))
            .map(suspension=>({machine, suspension}));

        if(additions.length === 0){
            showToast("These suspensions a  re already approved for this machine.", "info");
            return;
        }

        await dbAddAll(MASTERLIST_STORE, additions);
        await logAudit("MASTERLIST ADD", "Machine: " + machine + " | Suspensions: " + additions.map(item=>item.suspension).join(", "));
        document.getElementById("masterlistSuspensions").value = "";
        await loadMasterlist();
        await showAuditLog();
        showToast(additions.length + " suspension(s) approved for " + machine + ".", "success");
    }
    catch(error){
        showToast("Could not save masterlist: " + error.message, "error");
    }

}

async function removeSelectedMasterlist(){

    if(prompt("Enter Admin Password") !== getAdminPassword()){
        showToast("Unauthorized.", "error");
        return;
    }

    const selected =
        [...document.querySelectorAll(
            ".masterlistCheckbox:checked"
        )];

    if(selected.length === 0){
        showToast(
            "Select suspension(s) first.",
            "info"
        );
        return;
    }

    if(!confirm(
        `Remove ${selected.length} selected suspension(s) from the masterlist?\n\n` +
        "Existing records will stay, but new allocation and pullout will be blocked for these pairs until they are added again."
    )){
        return;
    }

    try{

        const safe =
            await createSnapshot(
                "pre-masterlist-batch-delete",
                selected.length + " entries"
            );

        if(
            !safe &&
            !confirm(
                "Snapshot failed. Remove approvals without an undo backup?"
            )
        ){
            return;
        }

        for(const item of selected){

            await dbDeleteOne(
                MASTERLIST_STORE,
                [
                    item.dataset.machine,
                    item.dataset.suspension
                ]
            );

            await logAudit(
                "MASTERLIST REMOVE",
                "Machine: " +
                item.dataset.machine +
                " | Suspension: " +
                item.dataset.suspension
            );

        }

        await loadMasterlist();
        await loadSnapshots();
        await showAuditLog();

        showToast(
            `${selected.length} approval(s) removed. Existing records were not deleted.`,
            "success"
        );

        if(safe){
            showUndoToast(
                "Masterlist entries removed. Undo?",
                safe.id
            );
        }

    }
    catch(error){

        showToast(
            "Could not remove masterlist entries: " +
            error.message,
            "error"
        );

    }

}
/* --------------------
AUDIT LOG
-------------------- */

async function showAuditLog(){

    const logs =
    await getAuditLog();

    const body =
    document.querySelector(
        "#auditTable tbody"
    );

    if(!body){
	return;
    }

    let html = "";

    logs
    .sort(
        (a,b)=>
        new Date(b.timestamp) -
        new Date(a.timestamp)
    )
    .forEach(log=>{

        html += `

        <tr>

            <td>
            ${
                new Date(
                    log.timestamp
                ).toLocaleString()
            }
            </td>

            <td>
            ${log.action}
            </td>

            <td>
            ${log.details}
            </td>

        </tr>

        `;

    });

    body.innerHTML = html;

}

async function logAudit(
    action,
    details
){

    await dbAddAll(
        "auditLog",
        [{
            timestamp:
            new Date().toISOString(),

            action:
            action,

            details:
            details
        }]
    );

    const keys =
    await dbGetAllKeys("auditLog");

    const excess =
    keys.length - MAX_AUDIT_LOGS;

    if(excess > 0){
        await dbDeleteByIds(
            "auditLog",
            keys.slice(0, excess)
        );
    }

}

async function clearAuditLog(){

    const password =
    prompt(
        "Enter Admin Password"
    );

    if(

        password !==
        getAdminPassword()

    ){

        showToast(
            "Unauthorized.",
            "error"
        );

        return;

    }

    await dbClear("auditLog");

    await logAudit(
        "SYSTEM",
        "Audit log cleared"
    );

    await showAuditLog();

    showToast(
        "Audit log cleared.",
        "success"
    );

}

/* --------------------
MACHINE ADMIN
-------------------- */

async function loadMachineList(){

    selectedMachine = "";

    const channel =
    document.getElementById(
        "machineChannel"
    ).value;

    const box =
    document.getElementById(
        "machineListBox"
    );

    box.innerHTML = "";

    const machines =

    channel === "UP"
    ? getMachinesUP()
    : getMachinesDN();

machines.forEach(machine=>{

    const div =
    document.createElement("div");

    div.className =
    "machineItem";

    div.innerText =
    machine;

    div.onclick =
    () => selectMachine(machine);

    box.appendChild(div);

});

}

function selectMachine(machine){

    selectedMachine = machine;

    document
    .querySelectorAll(
        ".machineItem"
    )
    .forEach(item=>{

        item.classList.remove(
            "machineSelected"
        );

        if(
            item.innerText.trim()
            === machine
        ){

            item.classList.add(
                "machineSelected"
            );

        }

    });

}

function addMachine(){

    const password =
    prompt(
        "Enter Admin Password"
    );

    if(
        password !==
        getAdminPassword()
    ){

        showToast(
            "Unauthorized.",
            "error"
        );

        return;

    }

    const machine =
    document
    .getElementById(
        "machineInput"
    )
    .value
    .trim()
    .toUpperCase();

    if(!machine){
        return;
    }

    const existing =
    [...document.querySelectorAll(
        ".machineItem"
    )]
    .some(
        x => x.innerText.trim() === machine
    );

    if(existing){

        showToast(
            "Machine already exists.",
            "error"
        );

        return;
    }

    const box =
    document.getElementById(
        "machineListBox"
    );

    const div =
    document.createElement("div");

    div.className =
    "machineItem";

    div.innerText =
    machine;

    div.onclick =
    () => selectMachine(machine);

    box.appendChild(div);

    document
    .getElementById(
        "machineInput"
    )
    .value = "";
}

function deleteMachine(){

    const password =
    prompt(
        "Enter Admin Password"
    );

    if(
        password !==
        getAdminPassword()
    ){

        showToast(
            "Unauthorized.",
            "error"
        );

        return;

    }

    if(
        selectedMachine === ""
    ){

        showToast(
            "Select machine first",
            "error"
        );

        return;
    }

    document
    .querySelectorAll(
        ".machineItem"
    )
    .forEach(item=>{

        if(
            item.innerText.trim()
            === selectedMachine
        ){

            item.remove();

        }

    });

    selectedMachine = "";

}

function saveMachineList(){

    const password =
    prompt(
        "Enter Admin Password"
    );

    if(
        password !==
        getAdminPassword()
    ){

        showToast(
            "Unauthorized.",
            "error"
        );

        return;

    }

    const channel =
    document.getElementById(
        "machineChannel"
    ).value;

    const machines =

    [...document.querySelectorAll(
        ".machineItem"
    )]

    .map(
        x => x.innerText.trim()
    );

    if(channel === "UP"){

        localStorage.setItem(

            "machinesUP",

            JSON.stringify(
                machines
            )

        );

    }
    else{

        localStorage.setItem(

            "machinesDN",

            JSON.stringify(
                machines
            )

        );

    }

    loadDropdowns();
    loadMasterlist();

    showToast(
        "Machines Saved",
        "success"
    );

}

/* --------------------
ALLOCATION
-------------------- */

async function saveAllocation(){

    const machine =
    document
    .getElementById(
        "allocMachine"
    )
    .value;

    const machineChannel =
    getMachineChannel(machine);

    if(
        machineChannel === ""
    ){

        showToast(
            "Machine has no channel assignment.",
            "info"

        );

        return;

    }

    const suspensions =

    document
    .getElementById(
        "allocSuspensions"
    )
    .value

    .split(/\r?\n/)
    .map(
        x=>x.trim().toUpperCase()
    )
    .filter(Boolean);

    if(
        suspensions.length === 0
    ){

        showToast(
            "No suspension numbers entered.",
            "info"

        );

        return;

    }

    if(!await validateMasterlist(machine, suspensions)){
        return;
    }

    const duplicates =

    suspensions.filter(
        (item,index)=>

        suspensions.indexOf(item)
        !== index

    );

    if(
        duplicates.length > 0
    ){

        showToast(

            "Duplicate in current batch:\n\n" +

            [...new Set(duplicates)]
            .join("\n"),

            "error"


        );

        return;

    }

const existingAllocations = [];

for(const suspension of suspensions){

    const existing =
    (
        await dbGetByIndex(
            "allocations",
            "suspensionKey",
            suspension.toUpperCase()
        )
    )[0];

    if(existing){

        existingAllocations.push(

            suspension +

            " (" +

            existing.machine +

            ")"
        );

    }

}

if(
    existingAllocations.length > 0
){

    showToast(

        "Suspension(s) already allocated:\n\n" +

        existingAllocations.join("\n"),

        "error"

    );

    return;

}

    for(
        let suspension
        of suspensions
    ){

        const suspensionChannel =
        getDirection(
            suspension
        );

        if(
            suspensionChannel
            !==
            machineChannel
        ){

            showToast(

                "Channel mismatch\n\n" +

                suspension +

                "\n" +

                suspensionChannel +

                " Suspension\n\n" +

                machine +

                "\n" +

                machineChannel +

                " Machine",

                "error"


            );

            return;

        }

    }

    const records =
    suspensions.map(
        suspension=>({

            machine:
            machine,

            direction:
            machineChannel,

            suspension:
            suspension,

            timestamp:
            new Date()
            .toISOString()

        })
    );

    await dbAddAll(
        "allocations",
        records
    );

    await dbAddAll(
        "allocationHistory",
        records
    );

	document
	.getElementById(
	    "allocSuspensions"
	)
	.value = "";

    await refreshDashboard();

    await showTopMachines();

    await showMachineHeatmap();

    await showActiveAllocations();

    await showSuspensionStatus();

    showToast(

        suspensions.length +

        " suspension(s) allocated.",

        "success"

    );

await logAudit(

    "ALLOCATE",

    `Machine: ${machine} | Qty: ${suspensions.length}`

);

await showAuditLog();
}

/* --------------------
PULLOUT
-------------------- */

async function savePullout(){

    const batchNo =
    document
    .getElementById(
        "batchNo"
    )
    .value
    .trim();

    if(
        batchNo === ""
    ){

        showToast(
            "Batch Number is required.",
            "error"

        );

        return;

    }

    const machine =
    document
    .getElementById(
        "pulloutMachine"
    )
    .value;

    if(
        machine === ""
    ){

        showToast(
            "Please select a machine.",
            "error"

        );

        return;

    }

    const machineChannel =
    getMachineChannel(
        machine
    );

    const suspensions =

    document
    .getElementById(
        "pulloutSuspensions"
    )
    .value

    .split(/\r?\n/)
    .map(
        x=>x.trim().toUpperCase()
    )
    .filter(Boolean);

    if(
        suspensions.length === 0
    ){

        showToast(
            "No suspension numbers entered.",
            "error"

        );

        return;

    }

    if(!await validateMasterlist(machine, suspensions)){
        return;
    }

    const duplicates =

    suspensions.filter(
        (item,index)=>

        suspensions.indexOf(item)
        !== index

    );

    if(
        duplicates.length > 0
    ){

        showToast(

            "Duplicate in current batch:\n\n" +

            [...new Set(
                duplicates
            )].join("\n"),

            "error"

        );

        return;

    }

    for(
        let suspension
        of suspensions
    ){

        const suspensionChannel =
        getDirection(
            suspension
        );

        if(
            suspensionChannel
            !==
            machineChannel
        ){

            showToast(

                "Channel mismatch\n\n" +

                suspension +

                "\n" +

                suspensionChannel +

                " Suspension\n\n" +

                machine +

                "\n" +

                machineChannel +

                " Machine",

                "error"

            );

            return;

        }

    }

const activeRecordsBySuspension = {};

const missing = [];

for(const suspension of suspensions){

    const matches =
    await dbGetByIndex(
        "allocations",
        "suspensionKey",
        suspension.toUpperCase()
    );

    if(matches.length === 0){
        missing.push(suspension);
        continue;
    }

    activeRecordsBySuspension[suspension] =
    matches;

    const otherMachine =
    matches.find(
        record =>
        record.machine !== machine
    );

    if(otherMachine){
        showToast(
            suspension +
            " belongs to machine " +
            otherMachine.machine,
            "error"
        );
        return;
    }
}

if(missing.length){
    showToast(
        "Not allocated:\n\n" +
        missing.join("\n"),
        "error"
    );
    return;
}

const currentShiftKey =
getCurrentShiftKey();

    const pulloutRecords = [];

    const allocatedIds = [];

    suspensions.forEach(
        suspension=>{

            (
                activeRecordsBySuspension[
                    suspension
                ] || []
            ).forEach(record=>{

                allocatedIds.push(
                    record.id
                );

            });

            pulloutRecords.push({

                batchNo: batchNo,

                machine: machine,

                direction: machineChannel,

                suspension: suspension,

                shiftKey: currentShiftKey,

                timestamp: new Date().toISOString()

            });

        }
    );

    await dbDeleteByIds(
        "allocations",
        allocatedIds
    );

	await dbAddAll(
        "pullouts",
        pulloutRecords
	);

	await showPulloutSummary();

	document
	.getElementById(
	    "batchNo"
	)
	.value = "";

    document
    .getElementById(
        "pulloutSuspensions"
    )
    .value = "";

    await refreshDashboard();

    await showTopMachines();

    await showMachineHeatmap();

    await showActiveAllocations();

    await showAllocationHistory();

    await showPulloutHistory();

    await showSuspensionStatus();

    showToast(

        suspensions.length +

        " suspension(s) pulled out.",

        "success"

    );

await logAudit(

    "PULLOUT",

    `Batch ${batchNo} | Machine: ${machine} | Qty: ${suspensions.length}`

);

await showAuditLog();

}

/* --------------------
ADMIN PASSWORD
-------------------- */

function getAdminPassword(){

    return localStorage.getItem(
        "adminPassword"
    ) || "8108";

}

async function copyBatchList(
    batchNo,
    shiftKey
){

    const pullouts =
    await getPullouts();

    const list =
    pullouts

    .filter(
        p =>
        p.batchNo === batchNo &&
        p.shiftKey === shiftKey
    )

    .map(p=>{

        const machineCode =
        p.machine.includes("-")
        ?
        p.machine.split("-").pop()
        :
        p.machine.slice(-3);

        return (
            p.batchNo +
            "\t" +
            machineCode +
            "\t" +
            p.suspension
        );

    })

    .join("\n");

    navigator
    .clipboard
    .writeText(
        list
    );

    showToast(
        "Batch list copied.",
        "success"
    );

}

function createShiftBackup(
    shiftKey
){

    return createSnapshot(
        "shift-change",
        "Shift " + shiftKey
    );

}

function showToast(
    message,
    type="info"
){

    const toast =
    document.createElement("div");

    toast.className =
    "toast " +

    (
        type === "success"
        ? "toastSuccess"
        :
        type === "error"
        ? "toastError"
        :
        "toastInfo"
    );

    toast.innerText =
    message;

    document
    .getElementById(
        "toastContainer"
    )
    .appendChild(
        toast
    );

    setTimeout(()=>{

        toast.remove();

    },3000);

}
function toggleMasterlistSelection(source){

    document
        .querySelectorAll(".masterlistCheckbox")
        .forEach(cb => {
            cb.checked = source.checked;
        });

}
/* --------------------
TABLE RENDERING
-------------------- */

async function showPulloutSummary(){

const currentShiftKey =
getCurrentShiftKey();

const pullouts =
await dbGetByIndex(
    "pullouts",
    "shiftKey",
    currentShiftKey
);

    const summary = {};

	pullouts
	.sort(
	    (a,b)=>
	    new Date(b.timestamp)
	   -
	    new Date(a.timestamp)
	)
	.forEach(item=>{

            if(
                !summary[
                    item.batchNo
                ]
            ){

                summary[
                    item.batchNo
                ] = {

                    machine:
                    item.machine,

                    qty:0,

                    timestamp:
                    item.timestamp,

                    shiftKey:
                    item.shiftKey

                };

            }

            summary[
                item.batchNo
            ].qty++;

        }
    );

    const body =
    document.querySelector(
        "#pulloutSummaryTable tbody"
    );

    if(!body){
	return;
    }

    let html = "";

const batchList =
Object.entries(summary)
.sort(
    (a,b)=>
    new Date(
        b[1].timestamp
    )
    -
    new Date(
        a[1].timestamp
    )
);

batchList.forEach(
    ([batch,data])=>{

            html += `

            <tr>

                <td>
                ${batch}
                </td>

                <td>
                ${data.machine}
                </td>

                <td>
                ${data.qty}
                </td>

                <td>

                <button
                class="btn"
                onclick="copyBatchList('${batch}','${data.shiftKey}')">

                Copy List

                </button>

                </td>

            </tr>

            `;

        });

    body.innerHTML = html;

}

async function showAllocationHistory(){

    const allocations =
    await getAllocationHistory();

    const body =
    document.querySelector(
        "#allocationHistoryTable tbody"
    );

    if(!body){
	return;
    }

    let html = "";

    allocations

    .sort(

        (a,b)=>

        new Date(
            b.timestamp
        )

        -

        new Date(
            a.timestamp
        )

    )

    .forEach(item=>{

        if(

            reportFilters.suspension &&

            !item.suspension
            .toUpperCase()
            .includes(
                reportFilters.suspension
            )

        ){
            return;
        }

        if(

            reportFilters.machine &&
            item.machine.toUpperCase()
            !==
            reportFilters.machine

        ){
            return;
        }

        html += `

        <tr>

            <td>
            <input
	    type="checkbox"
	    class="deleteAllocation"
	    data-time="${item.timestamp}"
	    data-suspension="${item.suspension}">
            </td>

            <td>
            ${new Date(
                item.timestamp
            ).toLocaleString()}
            </td>

            <td>
            ${item.machine}
            </td>

            <td>
            ${item.direction}
            </td>

            <td>
            ${item.suspension}
            </td>

            <td>
            <button
            class="btn editBtn"
            onclick="editAllocationRecord(
            '${item.timestamp}',
            '${item.suspension}'
            )">
            Edit
            </button>
            </td>


        </tr>

        `;

    });

    body.innerHTML = html;

}

async function editAllocationRecord(
    timestamp,
    suspension
){

    const password = prompt(

        "Admin Authorization Required\n\n" +

        "Enter Admin Password:"

    );

    if(
        password !== getAdminPassword()
    ){

        showToast(
	    "Unauthorized.",
	    "error"
	);

        return;
    }

    const records =
    await dbGetByIndex(
        "allocationHistory",
        "suspensionKey",
        suspension.toUpperCase()
    );

    const record =
    records.find(
        item =>
        item.timestamp === timestamp
    );

    if(!record){
        return;
    }

    currentEditType = "ALLOCATION";

    currentTimestamp = timestamp;

    currentSuspension = suspension;

    document.getElementById(
        "editMachine"
    ).value = record.machine;

    document.getElementById(
        "editBatch"
    ).value = "";

    document.getElementById(
        "editSuspension"
    ).value = record.suspension;

const machineChannel =
getMachineChannel(
    record.machine
);

const suspensionChannel =
getDirection(
    suspension
);

if(

    machineChannel !==
    suspensionChannel

){

    showToast(
        "Channel mismatch.",
        "error"
    );

    return;

}

    document
    .getElementById(
        "editModal"
    )
    .classList.add("show");

}

function getCurrentShiftKey(){

    return getShiftKey(
        new Date()
    );

}

async function editPulloutRecord(
    timestamp,
    suspension
){

    const password = prompt(

        "Admin Authorization Required\n\n" +

        "Enter Admin Password:"

    );

    if(
        password !== getAdminPassword()
    ){

        showToast(
            "Unauthorized.",
            "error"
        );

        return;
    }

    const records =
    await dbGetByIndex(
        "pullouts",
        "suspensionKey",
        suspension.toUpperCase()
    );

    const record =
    records.find(
        item =>
        item.timestamp === timestamp
    );

    if(!record){
        return;
    }

    currentEditType = "PULLOUT";

    currentTimestamp = timestamp;

    currentSuspension = suspension;

    document.getElementById(
        "editMachine"
    ).value = record.machine;

    document.getElementById(
        "editBatch"
    ).value = record.batchNo;

    document.getElementById(
        "editSuspension"
    ).value = record.suspension;

    document
    .getElementById(
        "editModal"
    )
    .classList.add("show");

}

function closeEditModal(){

    document
    .getElementById(
        "editModal"
    )
    .classList.remove("show");

}

function showDetailModal(html){

    document.getElementById(
        "detailContent"
    ).innerHTML = html;

    document.getElementById(
        "detailModal"
    ).classList.add(
        "show"
    );

}

function closeDetailModal(){

    document.getElementById(
        "detailModal"
    ).classList.remove(
        "show"
    );

}

async function saveEdit(){

    if(
        currentEditType ===
        "ALLOCATION"
    ){

        const record =
        (
            await dbGetByIndex(
                "allocationHistory",
                "suspensionKey",
                currentSuspension.toUpperCase()
            )
        ).find(
            item =>

            item.timestamp ===
            currentTimestamp

        );

const oldSuspension =
currentSuspension;

const newSuspension =
document.getElementById(
    "editSuspension"
)
.value
.trim()
.toUpperCase();

const newMachine =
document.getElementById(
    "editMachine"
)
.value
.trim()
.toUpperCase();

if(!await validateMasterlist(newMachine, [newSuspension])){
    return;
}

const validMachines = [

    ...getMachinesUP(),

    ...getMachinesDN()

];

if(

    !validMachines.includes(
        newMachine
    )

){

    showToast(
        "Invalid machine.",
        "error"
    );

    return;

}

const machineChannel =
getMachineChannel(
    newMachine
);

const suspensionChannel =
getDirection(
    newSuspension
);

if(
    machineChannel !==
    suspensionChannel
){
    showToast(
        "Channel mismatch.",
        "error"
    );
    return;
}

if(record){

const duplicates =
await dbGetByIndex(
    "allocations",
    "suspensionKey",
    newSuspension.toUpperCase()
);

const duplicateSuspension =
duplicates.some(
    item =>
        item.timestamp !== currentTimestamp
);

if(duplicateSuspension){
    showToast(
        "Suspension already exists.",
        "error"
    );
    return;
}

    record.machine =
    newMachine;

    record.suspension =
    newSuspension;

    record.direction =
    getMachineChannel(
        newMachine
    );

}

        if(record){

            await dbAddAll(
                "allocationHistory",
                [record]
            );

        }

let activeAllocations =
await getAllocations();

const activeRecord =
activeAllocations.find(
    item =>

    item.timestamp ===
    currentTimestamp

    &&

    item.suspension ===
    oldSuspension
);

if(activeRecord){

    activeRecord.machine =
    newMachine;

    activeRecord.suspension =
    newSuspension;

    activeRecord.direction =
    getMachineChannel(
        newMachine
    );

}

await saveAllocations(
    activeAllocations
);

await reconcileActiveAllocations();

await logAudit(

    "EDIT ALLOCATION",

    document.getElementById(
        "editSuspension"
    ).value

);

await showAuditLog();

    }

    if(
        currentEditType ===
        "PULLOUT"
    ){

        const record =
        (
            await dbGetByIndex(
                "pullouts",
                "suspensionKey",
                currentSuspension.toUpperCase()
            )
        ).find(
            item =>

            item.timestamp ===
            currentTimestamp

        );

const machine =

document.getElementById(
    "editMachine"
)
.value
.trim()
.toUpperCase();

const suspension =

document.getElementById(
    "editSuspension"
)
.value
.trim()
.toUpperCase();

if(!await validateMasterlist(machine, [suspension])){
    return;
}

const machineChannel =
getMachineChannel(
    machine
);

const validMachines = [
    ...getMachinesUP(),
    ...getMachinesDN()
];

if(
    !validMachines.includes(machine)
){
    showToast(
        "Invalid machine.",
        "error"
    );
    return;
}

const suspensionChannel =
getDirection(
    suspension
);

if(

    machineChannel !==
    suspensionChannel

){

    showToast(
        "Channel mismatch.",
        "error"
    );

    return;

}

        if(record){

            record.machine = machine;

            record.batchNo =
            document.getElementById(
                "editBatch"
            ).value;

            record.suspension = suspension;
            record.direction = machineChannel;

        }

        if(record){

            await dbAddAll(
                "pullouts",
                [record]
            );
        }

await logAudit(

    "EDIT PULLOUT",

    document.getElementById(
        "editSuspension"
    ).value

);

await showAuditLog();

    }

showToast(
    "Record updated successfully.",
    "success"
);

    closeEditModal();

    await showAllocationHistory();

    await showPulloutHistory();

    await showSuspensionStatus();

    await showActiveAllocations();

    await showPulloutSummary();

    await refreshDashboard();

    await showTopMachines();

    await showMachineHeatmap();

}

async function showPulloutHistory(){

    const pullouts =
    await getPullouts();

    const body =
    document.querySelector(
        "#pulloutHistoryTable tbody"
    );

    if(!body){
	return;
    }

    let html = "";

    pullouts

    .sort(

        (a,b)=>

        new Date(
            b.timestamp
        )

        -

        new Date(
            a.timestamp
        )

    )

    .forEach(item=>{

        if(

            reportFilters.suspension &&

            !item.suspension
            .toUpperCase()
            .includes(
                reportFilters.suspension
            )

        ){
            return;
        }

        if(

            reportFilters.machine &&
            item.machine.toUpperCase()
            !==
            reportFilters.machine

        ){
            return;
        }

        if(

            reportFilters.batch &&

            !item.batchNo
            .toUpperCase()
            .includes(
                reportFilters.batch
            )

        ){
            return;
        }

        html += `

        <tr>

            <td>
            <input
	    type="checkbox"
	    class="deletePullout"
	    data-time="${item.timestamp}"
	    data-suspension="${item.suspension}">
            </td>

            <td>
            ${item.batchNo}
            </td>

            <td>
            ${new Date(
                item.timestamp
            ).toLocaleString()}
            </td>

            <td>
            ${item.machine}
            </td>

            <td>
            ${item.direction}
            </td>

            <td>
            ${item.suspension}
            </td>

            <td>
            <button
            class="btn editBtn"
            onclick="editPulloutRecord(
            '${item.timestamp}',
            '${item.suspension}'
            )">
            Edit
            </button>
            </td>

        </tr>

        `;

    });

    body.innerHTML = html;

}

/* --------------------
REPORTS
-------------------- */

let reportFilters = {

    suspension:"",
    machine:"",
    batch:"",
    status:"",
    reportType:""

};

async function applyReportFilters(){

    reportFilters.suspension =

        document
        .getElementById(
            "filterSuspension"
        )
        .value
        .trim()
        .toUpperCase();

    reportFilters.machine =

        document
        .getElementById(
            "filterMachine"
        )
        .value
        .toUpperCase();

    reportFilters.batch =

        document
        .getElementById(
            "filterBatch"
        )
        .value
        .trim()
        .toUpperCase();

    reportFilters.status =

        document
        .getElementById(
            "filterStatus"
        )
        .value;

    reportFilters.reportType =

	document
	.getElementById(
	   "filterReportType"
	)
	.value;

    refreshReportDisplay();

    await showSuspensionStatus();

    await showAllocationHistory();

    await showPulloutHistory();

    await showPulloutSummary();

}

function getShiftKey(timestamp){

    const date =
    new Date(timestamp);

    const minutes =
        date.getHours() * 60 +
        date.getMinutes();

    const shiftDate =
    new Date(date);

    if(minutes < 450){

        shiftDate.setDate(
            shiftDate.getDate() - 1
        );

    }

    const yyyy =
    shiftDate.getFullYear();

    const mm =
    String(
        shiftDate.getMonth()+1
    ).padStart(2,"0");

    const dd =
    String(
        shiftDate.getDate()
    ).padStart(2,"0");

    const shift =
    getShiftFromTimestamp(
        timestamp
    );

    return `${yyyy}-${mm}-${dd}-${shift}`;
}

async function showSuspensionStatus(){

    const allocationHistory =
    await getAllocationHistory();

    const pullouts =
    await getPullouts();

    const body =
    document.querySelector(
        "#suspensionStatusTable tbody"
    );

    if(!body){
        return;
    }

    let html = "";

    const latestStatus = {};

const resetTimestamp =
localStorage.getItem(
    "activeResetTimestamp"
);

allocationHistory

.filter(
    item =>
    !resetTimestamp ||
    new Date(item.timestamp)
    >=
    new Date(
        resetTimestamp
    )
)

.forEach(item=>{

        if(
            !latestStatus[item.suspension]
            ||
            new Date(item.timestamp) >
            new Date(
                latestStatus[item.suspension]
                .timestamp
            )
        ){

            latestStatus[item.suspension] = {

                suspension:
                item.suspension,

                machine:
                item.machine,

                batchNo:"",

                status:
                "ACTIVE",

                timestamp:
                item.timestamp

            };

        }

    });

pullouts

.filter(
    item =>
    !resetTimestamp ||
    new Date(item.timestamp)
    >=
    new Date(
        resetTimestamp
    )
)

.forEach(item=>{

        if(
            !latestStatus[item.suspension]
            ||
            new Date(item.timestamp) >
            new Date(
                latestStatus[item.suspension]
                .timestamp
            )
        ){

            latestStatus[item.suspension] = {

                suspension:
                item.suspension,

                machine:
                item.machine,

                batchNo:
                item.batchNo,

                status:
                "PULLED OUT",

                timestamp:
                item.timestamp

            };

        }

    });

    Object.values(latestStatus)

    .sort(
        (a,b)=>
        new Date(
            b.timestamp
        )
        -
        new Date(
            a.timestamp
        )
    )

    .forEach(item=>{

        const batchNo =
        item.batchNo || "";

        const status =
        item.status;

        if(
            reportFilters.suspension &&
            !item.suspension
            .toUpperCase()
            .includes(
                reportFilters.suspension
            )
        ){
            return;
        }

        if(
            reportFilters.machine &&
            item.machine.toUpperCase()
            !==
            reportFilters.machine
        ){
            return;
        }

        if(
            reportFilters.batch &&
            !batchNo
            .toUpperCase()
            .includes(
                reportFilters.batch
            )
        ){
            return;
        }

        if(
            reportFilters.status &&
            status !==
            reportFilters.status
        ){
            return;
        }

        const statusBadge =
        status === "ACTIVE"
        ?
        '<span class="badge badge-active">ACTIVE</span>'
        :
        '<span class="badge badge-pulled">PULLED OUT</span>';

        html += `
        <tr>
            <td>
                <input
                type="checkbox"
                class="deleteStatus"
                data-suspension="${item.suspension}">
            </td>

            <td>
                ${item.suspension}
            </td>

            <td>
                ${item.machine}
            </td>

            <td>
                ${statusBadge}
            </td>

            <td>
                ${batchNo}
            </td>
        </tr>
        `;

    });

    body.innerHTML = html;

}

async function reconcileActiveAllocations(){

const resetTimestamp =
localStorage.getItem(
    "activeResetTimestamp"
);

    const latestStatus = {};

(await getAllocationHistory())

.filter(
    item =>
    !resetTimestamp ||
    new Date(item.timestamp)
    >=
    new Date(resetTimestamp)
)

.forEach(item=>{

        if(
            !latestStatus[item.suspension]
            ||
            new Date(item.timestamp) >
            new Date(
                latestStatus[item.suspension]
                .timestamp
            )
        ){

            latestStatus[item.suspension] = {

                suspension:
                item.suspension,

                machine:
                item.machine,

                direction:
                item.direction,

                timestamp:
                item.timestamp,

                status:
                "ACTIVE"

            };

        }

    });

(await getPullouts())

.filter(
    item =>
    !resetTimestamp ||
    new Date(item.timestamp)
    >=
    new Date(resetTimestamp)
)

.forEach(item=>{

        if(
            !latestStatus[item.suspension]
            ||
            new Date(item.timestamp) >
            new Date(
                latestStatus[item.suspension]
                .timestamp
            )
        ){

            latestStatus[item.suspension] = {

                suspension:
                item.suspension,

                machine:
                item.machine,

                direction:
                item.direction,

                timestamp:
                item.timestamp,

                status:
                "PULLED OUT"

            };

        }

    });

    const activeAllocations =

    Object.values(
        latestStatus
    )

    .filter(
        item =>
        item.status ===
        "ACTIVE"
    )

    .map(item=>({

        suspension:
        item.suspension,

        machine:
        item.machine,

        direction:
        item.direction,

        timestamp:
        item.timestamp

    }));

    await saveAllocations(
        activeAllocations
    );

}

async function searchSuspension(){

    const suspension =

    document
    .getElementById(
        "searchSuspension"
    )
    .value
    .trim();

    if(
        suspension === ""
    ){

        showToast(
            "Enter a suspension number.",
            "info"

        );

        return;

    }

const allocationHistory =
await dbGetByIndex(
    "allocationHistory",
    "suspensionKey",
    suspension.toUpperCase()
);

const pullouts =
await dbGetByIndex(
    "pullouts",
    "suspensionKey",
    suspension.toUpperCase()
);

const allocation =
allocationHistory
.sort(
    (a,b) =>
    new Date(b.timestamp) -
    new Date(a.timestamp)
)
.at(0);

if(
    !allocation
){

    showToast(
        "Suspension not found.",
        "error"

    );

    return;

    }

let latestRecord = null;

allocationHistory.forEach(item=>{

    if(
        !latestRecord ||
        new Date(item.timestamp) >
        new Date(latestRecord.timestamp)
    ){

        latestRecord = {

            status:"ACTIVE",

            batchNo:"",

            machine:item.machine,

            direction:item.direction,

            timestamp:item.timestamp

        };

    }

});

pullouts.forEach(item=>{

    if(
        !latestRecord ||
        new Date(item.timestamp) >
        new Date(latestRecord.timestamp)
    ){

        latestRecord = {

            status:"PULLED OUT",

            batchNo:item.batchNo,

            machine:item.machine,

            direction:item.direction,

            timestamp:item.timestamp

        };

    }

});

showDetailModal(`

    <p>
        <strong>Suspension:</strong>
        ${allocation.suspension}
    </p>

    <p>
        <strong>Machine:</strong>
        ${latestRecord.machine}
    </p>

    <p>
        <strong>Channel:</strong>
        ${latestRecord.direction}
    </p>

    <p>
        <strong>Status:</strong>
        ${latestRecord.status}
    </p>

    <p>
        <strong>Batch No:</strong>
        ${latestRecord.batchNo}
    </p>

    <p>
        <strong>Last Activity:</strong>
        ${new Date(
            latestRecord.timestamp
        ).toLocaleString()}
    </p>

`);

}

function loadDropdowns(){

    const machines = [

        ...getMachinesUP(),
        ...getMachinesDN()

    ];


    const machineLists = [

        document.getElementById(
            "allocMachine"
        ),

        document.getElementById(
            "pulloutMachine"
        ),

        document.getElementById(
            "filterMachine"
        ),

        document.getElementById(
            "masterlistMachine"
        )

    ];

machineLists.forEach(list=>{
    if(!list) return;

    list.innerHTML = "";

    if(
        list.id === "filterMachine"
    ){

        list.add(
            new Option(
                "ALL",
                ""
            )
        );

    }

    machines.forEach(machine=>{

        list.add(
            new Option(
                machine,
                machine
            )
        );

    });

});

}

function loadAdminData(){

    document.getElementById(
        "adminPassword"
    ).value =

    localStorage.getItem(
        "adminPassword"
    ) || "";

}

function saveAdminPassword(){

    const oldPassword =
    prompt(
        "Enter current password"
    );

    if(
        oldPassword !==
        getAdminPassword()
    ){

        showToast(
            "Incorrect current password.",
            "error"
        );

        return;

    }

    const newPassword =
    document.getElementById(
        "adminPassword"
    ).value
    .trim();

    if(newPassword === ""){

        showToast(
            "Password cannot be blank.",
            "error"
        );

        return;

    }

    localStorage.setItem(
        "adminPassword",
        newPassword
    );

    showToast(
        "Admin password updated.",
        "success"
    );

}

/* --------------------
STORAGE USAGE
-------------------- */

async function getStorageEstimate(){

    if(
        navigator.storage &&
        navigator.storage.estimate
    ){
        return await navigator.storage.estimate();
    }

    return {};

}

async function checkStorageUsage(){

    const estimate =
    await getStorageEstimate();

    const usage =
    estimate.usage || 0;

    const quota =
    estimate.quota || 0;

    const usedKB =
    Math.round(
        usage / 1024
    );

    console.log(
        `Storage Used: ${usedKB} KB`
    );

    const ratio =
    quota > 0
    ? usage / quota
    : 0;

    if(
        quota > 0 &&
        ratio > 0.8
    ){
        showToast(
            "Storage usage is high. Consider backup.",
            "info"
        );

    }

    if(
        quota > 0 &&
        ratio > 0.9
    ){

        showToast(
            "WARNING: Storage nearly full. Please backup data now.",
            "error"
        );

    }

    const historyCount =
    await dbCount("allocationHistory");

    if(historyCount > 10000){

        showToast(
            `Allocation History contains ${historyCount} records.`,
            "info"
        );

    }

    const pulloutCount =
    await dbCount("pullouts");

    if(pulloutCount > 5000){

        showToast(
            `Pullout History contains ${pulloutCount} records.`,
            "info"
        );

    }

    const auditCount =
    await dbCount("auditLog");

    if(auditCount > 10000){

        showToast(
            `Audit Log contains ${auditCount} records.`,
            "info"
        );

    }

    await updateStorageDisplay();

}

async function updateStorageDisplay(){

    const estimate =
    await getStorageEstimate();

    const element =
    document.getElementById(
        "storageUsage"
    );

    if(!element){
        return;
    }

    if(
        !estimate.usage
    ){
        element.textContent = "unavailable";
        return;
    }

    const usageKB =
    estimate.usage / 1024;

    if(usageKB < 1024){

        element.textContent =
        usageKB.toFixed(1) + " KB";

    }else{

        element.textContent =
        (usageKB / 1024).toFixed(2) + " MB";

    }

    if(
        estimate.quota
    ){

        element.textContent +=
        " of " +
        (
            estimate.quota / 1024 / 1024
        ).toFixed(0) +
        " MB available";

    }

}

async function showStorageBreakdown(){

    for(const storeName of DATA_STORES){

        console.log(
            storeName + ":",
            await dbCount(storeName),
            "records"
        );

    }

}

/* --------------------
BACKUP / RESTORE
-------------------- */

async function buildBackupObject(){

    const stores =
    await readAllStoresAtomic();

    const backup = {

        exportDate:
        new Date()
        .toISOString(),

        adminPassword:
        getAdminPassword(),

        allocations:
        stripInternalFields(
            stores.allocations
        ),

	allocationHistory:
        stripInternalFields(
            stores.allocationHistory
        ),

        pullouts:
        stripInternalFields(
            stores.pullouts
        ),

        auditLog:
        stripInternalFields(
            stores.auditLog
        )
        .sort(
            (a,b)=>
            new Date(b.timestamp) -
            new Date(a.timestamp)
        ),

        machinesUP:
        getMachinesUP(),

        machinesDN:
        getMachinesDN(),

        suspensionMasterlist:
        stores[MASTERLIST_STORE].map(item=>({
            machine: item.machine,
            suspension: item.suspension
        }))

    };

    return backup;

}

function downloadJSON(fileName, obj){

    const blob =
    new Blob(

        [
            JSON.stringify(
                obj,
                null,
                2
            )
        ],

        {
            type:
            "application/json"
        }

    );

    const url =
    URL.createObjectURL(
        blob
    );

    const link =
    document.createElement(
        "a"
    );

    link.href =
    url;

    link.download =
    fileName;

    link.click();

    setTimeout(
        () => URL.revokeObjectURL(url),
        1000
    );

}

async function backupNow(){

    const backup =
    await buildBackupObject();

    const now =
    new Date();

    const yyyy =
    now.getFullYear();

    const mm =
    String(
        now.getMonth()+1
    ).padStart(2,"0");

    const dd =
    String(
        now.getDate()
    ).padStart(2,"0");

    const hh =
    String(
        now.getHours()
    ).padStart(2,"0");

    const mi =
    String(
        now.getMinutes()
    ).padStart(2,"0");

	const shift =
	getShift();

	const fileName =

   	 yyyy + "-" +
  	  mm + "-" +
  	  dd +

  	  "_" +
	
  	  hh + "-" +
  	  mi +

  	  "_" +

   	 shift +

  	  "_" +

   	 "Logger Backup.json";

    downloadJSON(
        fileName,
        backup
    );

}

async function clearReportFilters(){

    document.getElementById(
        "filterSuspension"
    ).value = "";

    document.getElementById(
        "filterMachine"
    ).value = "";

    document.getElementById(
        "filterBatch"
    ).value = "";

    document.getElementById(
        "filterStatus"
    ).value = "";

    document.getElementById(
        "filterReportType"
    ).value = "";

    reportFilters = {

        suspension:"",
        machine:"",
        batch:"",
        status:"",
	reportType:""

    };

    refreshReportDisplay();

    await showSuspensionStatus();

    await showAllocationHistory();

    await showPulloutHistory();

    await showPulloutSummary();

}

function editSelectedRecord(){

    showToast(
        "Edit feature coming soon.",
        "info"

    );

}

async function exportFilteredReport(){

    const type =

    reportFilters.reportType;

    if(
        type === "ALLOCATION"
    ){
        await exportAllocationHistory();
        return;
    }

    if(
        type === "PULLOUT"
    ){
        await exportPulloutHistory();
        return;
    }

    if(
        type === "STATUS"
    ){
        await exportSuspensionStatus();
        return;
    }

    if(type === ""){

	    await exportAllocationHistory();
	    await exportPulloutHistory();
	    await exportSuspensionStatus();

   	 return;

	}

}

async function deleteSelectedRecord(){

    const checkedStatus =
    document.querySelectorAll(
        ".deleteStatus:checked"
    );

    const checkedAllocations =
    document.querySelectorAll(
        ".deleteAllocation:checked"
    );

    const checkedPullouts =
    document.querySelectorAll(
        ".deletePullout:checked"
    );

    const total =
        checkedStatus.length +
        checkedAllocations.length +
        checkedPullouts.length;

    if(total === 0){

        showToast(
            "Select record(s) first.",
            "info"

        );

        return;
    }

const confirmation = prompt(
    "You are about to delete " +
    total +
    " record(s).\n\nType DELETE to continue."
);

if(
    confirmation !== "DELETE"
){

    showToast(
        "Deletion cancelled.",
        "info"
    );

    return;
}

    const safe =
    await createSnapshot(
        "pre-delete",
        "Deleted " + total + " record(s)"
    );

    const historyRecords =
    await getAllocationHistory();

    const pulloutRecords =
    await getPullouts();

    let allocations =
    historyRecords;

    let pullouts =
    pulloutRecords;

    checkedAllocations.forEach(cb=>{

        allocations =
        allocations.filter(item=>

            !(
                item.timestamp ===
                cb.dataset.time

                &&

                item.suspension ===
                cb.dataset.suspension
            )
        );

    });

    checkedPullouts.forEach(cb=>{

        pullouts =
        pullouts.filter(item=>

            !(
                item.timestamp ===
                cb.dataset.time

                &&

                item.suspension ===
                cb.dataset.suspension
            )
        );

    });

    checkedStatus.forEach(cb=>{

        allocations =
        allocations.filter(item=>

            item.suspension !==
            cb.dataset.suspension

        );

    });

    checkedStatus.forEach(cb=>{

        pullouts =
        pullouts.filter(item=>

            item.suspension !==
            cb.dataset.suspension

        );

    });

    await dbDeleteByIds(
        "allocationHistory",
        historyRecords
        .filter(item => !allocations.includes(item))
        .map(item => item.id)
    );

    await dbDeleteByIds(
        "pullouts",
        pulloutRecords
        .filter(item => !pullouts.includes(item))
        .map(item => item.id)
    );

    await reconcileActiveAllocations();

    await showSuspensionStatus();
    await showAllocationHistory();
    await showPulloutHistory();
    await showActiveAllocations();

    await showPulloutSummary();
    await refreshDashboard();
    await showTopMachines();
    await showMachineHeatmap();

await logAudit(
    "DELETE",
    "Deleted records"
);

await showAuditLog();

showToast(
    "Records deleted.",
    "success"
);

if(safe){

    showUndoToast(
        "Records deleted. Undo?",
        safe.id
    );

}

}

function downloadCSV(
    fileName,
    csvContent
){

    const blob =
    new Blob(

        [csvContent],

        {
            type:
            "text/csv;charset=utf-8;"
        }

    );

    const link =
    document.createElement(
        "a"
    );

    link.href =
    URL.createObjectURL(
        blob
    );

    link.download =
        fileName;

    link.click();

}

async function exportAllocationHistory(){

    const allocations =
    (await getAllocationHistory()).filter(item=>{

        if(
            reportFilters.suspension &&
            !item.suspension
            .toUpperCase()
            .includes(
                reportFilters.suspension
            )
        ){
            return false;
        }

        if(
            reportFilters.machine &&
            item.machine.toUpperCase()
            !==
            reportFilters.machine
        ){
            return false;
        }

        return true;

    });

    let csv =
    "Date,Machine,Direction,Suspension\n";

    allocations
    .sort(
        (a,b)=>
        new Date(
            b.timestamp
        )
        -
        new Date(
            a.timestamp
        )
    )
    .forEach(item=>{

        csv +=
        `"${new Date(
            item.timestamp
        ).toLocaleString()}",` +
        `"${item.machine}",` +
        `"${item.direction}",` +
        `"${item.suspension}"\n`;

    });

    downloadCSV(
        "AllocationHistory.csv",
        csv
    );

}

async function exportPulloutHistory(){

    let csv =
    "Batch No,Date,Machine,Direction,Suspension\n";

    (await getPullouts())
    .forEach(item=>{

        csv +=
        `"${item.batchNo}",` +
        `"${new Date(
            item.timestamp
        ).toLocaleString()}",` +
        `"${item.machine}",` +
        `"${item.direction}",` +
        `"${item.suspension}"\n`;

    });

    downloadCSV(
        "PulloutHistory.csv",
        csv
    );

}

async function exportSuspensionStatus(){

    const history =
    await getAllocationHistory();

    const pullouts =
    await getPullouts();

    const latestStatus = {};

    history.forEach(item=>{

        if(
            !latestStatus[item.suspension]
            ||
            new Date(item.timestamp) >
            new Date(
                latestStatus[item.suspension]
                .timestamp
            )
        ){

            latestStatus[item.suspension] = {

                suspension:item.suspension,
                machine:item.machine,
                status:"ACTIVE",
                batchNo:"",
                timestamp:item.timestamp

            };

        }

    });

    pullouts.forEach(item=>{

        if(
            !latestStatus[item.suspension]
            ||
            new Date(item.timestamp) >
            new Date(
                latestStatus[item.suspension]
                .timestamp
            )
        ){

            latestStatus[item.suspension] = {

                suspension:item.suspension,
                machine:item.machine,
                status:"PULLED OUT",
                batchNo:item.batchNo,
                timestamp:item.timestamp

            };

        }

    });

    let csv =
    "Suspension,Machine,Status,Batch No\n";

    Object.values(latestStatus)
    .forEach(item=>{

        csv +=
        `"${item.suspension}",` +
        `"${item.machine}",` +
        `"${item.status}",` +
        `"${item.batchNo}"\n`;

    });

    downloadCSV(
        "SuspensionStatus.csv",
        csv
    );

}

/* --------------------
DASHBOARD
-------------------- */

async function showMachineHeatmap(){

    const container =
    document.getElementById(
        "machineHeatmap"
    );

    if(!container){
        return;
    }

    const allocations =
    await getAllocations();

    const machineCounts = {};

    allocations.forEach(item=>{

        machineCounts[item.machine] =
        (machineCounts[item.machine] || 0) + 1;

    });

    const machines = [

        ...getMachinesUP(),
        ...getMachinesDN()

    ];

    let html = "";

    machines.forEach(machine=>{

        const count =
        machineCounts[machine] || 0;

        let cls;

        if(count > 21){

            cls =
            "heatmapRed";

        }
        else if(count === 21){

            cls =
            "heatmapGreen";

        }
        else{

            cls =
            "heatmapYellow";

        }

        html += `
        <div class="machineTile ${cls}"
	onclick="showMachineAllocations('${machine}')">

            <div>${machine}</div>

            <div class="count">
                ${count}
            </div>

        </div>
        `;

    });

    container.innerHTML = html;

}

async function showMachineAllocations(
    machine
){

    const allocations =
    (await getAllocations())
    .filter(
        item =>
        item.machine === machine
    )
    .sort(
        (a,b)=>
        a.suspension.localeCompare(
            b.suspension
        )
    );

    let html = `
        <p>
            <strong>
                Machine:
            </strong>
            ${machine}
        </p>

        <p>
            <strong>
                Active Suspensions:
            </strong>
            ${allocations.length}
        </p>

        <hr>
    `;

    if(
        allocations.length === 0
    ){

        html += `
            <p>
                No active suspensions.
            </p>
        `;

    }else{

        html += `
            <div
            style="
                max-height:300px;
                overflow-y:auto;
            ">
        `;

        allocations.forEach(item=>{

            html += `
                <div
                style="
                    padding:6px 8px;
                    border-bottom:
                    1px solid #e5e7eb;
                ">
                    ${item.suspension}
                </div>
            `;

        });

        html += `
            </div>
        `;

    }

    showDetailModal(
        html
    );

}

async function showTopMachines(){

    const currentShiftKey =
    getCurrentShiftKey();

    const allocations =
    (await getAllocationHistory())
    .filter(
        item =>
        getShiftKey(
            item.timestamp
        ) === currentShiftKey
    );

    const machineChart =
    document.getElementById(
        "machineChart"
    );

    if(!machineChart){
        return;
    }

    let html = "";

    const summary = {};

    allocations.forEach(item=>{

        summary[item.machine] =
        (
            summary[item.machine]
            || 0
        ) + 1;

    });

    const ranking =
    Object.entries(summary)
    .sort(
        (a,b)=>b[1]-a[1]
    )
    .slice(0,5);

    if(
        ranking.length === 0
    ){

        machineChart.innerHTML =
        "<div>No allocation data this shift</div>";

        return;

    }

    const maxCount =
    ranking[0][1];

    const chartHeight = 260;

    ranking.forEach(
        ([machine,count])=>{

	    const height =
	        (count / maxCount) * chartHeight
	    ;

            html += `
            <div class="chartBarGroup">

                <div class="chartValue">
                    ${count}
                </div>

                <div
                class="chartBar"
                style="height:${height}px">
                </div>

                <div class="chartLabel">
                    ${machine}
                </div>

            </div>
            `;

        }
    );

    machineChart.innerHTML = html;

}


function getShiftFromTimestamp(timestamp){

    const date =
    new Date(timestamp);

    const totalMinutes =
        date.getHours()*60 +
        date.getMinutes();

    if(
        totalMinutes >= 450 &&
        totalMinutes < 1170
    ){
        return "DAY";
    }

    return "NIGHT";
}

function refreshReportDisplay(){

    const reportType =

    reportFilters.reportType;

    const statusCard =
    document.getElementById(
        "statusCard"
    );

    const allocationCard =
    document.getElementById(
        "allocationCard"
    );

    const pulloutCard =
    document.getElementById(
        "pulloutCard"
    );

    statusCard.style.display="none";
    allocationCard.style.display="none";
    pulloutCard.style.display="none";

    if(
        reportType === ""
    ){

        statusCard.style.display="block";
        allocationCard.style.display="block";
        pulloutCard.style.display="block";

    }

    if(
        reportType === "STATUS"
    ){

        statusCard.style.display="block";

    }

    if(
        reportType === "ALLOCATION"
    ){

        allocationCard.style.display="block";

    }

    if(
        reportType === "PULLOUT"
    ){

        pulloutCard.style.display="block";

    }

}

function shiftMaintenance(){

    const lastShift =
    localStorage.getItem(
        "lastShiftKey"
    );

    const currentShift =
    getCurrentShiftKey();

    if(lastShift === currentShift){
        return;
    }

    if(lastShift){
        createShiftBackup(
            lastShift
        );
    }

    localStorage.setItem(
        "lastShiftKey",
        currentShift
    );
}

async function resetActiveData(){

    const password =
    prompt(
        "Enter Admin Password"
    );

    if(
        password !==
        getAdminPassword()
    ){
        showToast(
            "Unauthorized.",
            "error"
        );
        return;
    }

    const confirmation =
    prompt(
        "TYPE RESET ACTIVE"
    );

    if(
        confirmation !==
        "RESET ACTIVE"
    ){

	showToast(
	    "Cancelled.",
	    "info"
	);

        return;
    }

    const safe =
    await createSnapshot(
        "pre-reset-active",
        "Reset Active Data"
    );

    localStorage.setItem(
        "activeResetTimestamp",
        new Date().toISOString()
    );

    await dbClear("allocations");

    await refreshDashboard();

    await showActiveAllocations();

    await showSuspensionStatus();

    await showMachineHeatmap();

    await showTopMachines();

    showToast(
        "Operational restart completed.",
        "success"
    );

    if(safe){

        showUndoToast(
            "Active data reset. Undo?",
            safe.id
        );

    }

}

async function resetSystem(){

    const password =
    prompt(
        "Enter Admin Password"
    );

    if(
        password !==
        getAdminPassword()
    ){

        showToast(
            "Unauthorized.",
            "error"
        );

        return;

    }

    const confirmation =
    prompt(
        "TYPE RESET TO DELETE ALL DATA"
    );

    if(
        confirmation !== "RESET"
    ){

        showToast(
            "Cancelled.",
            "info"
        );

        return;

    }

    const safe =
    await createSnapshot(
        "pre-reset-system",
        "Reset All Data"
    );

    for(const storeName of DATA_STORES){
        await dbClear(storeName);
    }

    localStorage.removeItem(
        "lastShiftKey"
    );

    await refreshDashboard();

    await showActiveAllocations();

    await showAllocationHistory();

    await showPulloutHistory();

    await showPulloutSummary();

    await showSuspensionStatus();

    await showAuditLog();

    await showTopMachines();

    await showMachineHeatmap();

    showToast(
        "Production logs reset. Machine settings and masterlist kept.",
        "success"
    );

    if(safe){

        showUndoToast(
            "All data reset. Undo?",
            safe.id
        );

    }

}

async function restoreData(event){

    const file =
    event.target.files[0];

    if(!file){

        return;

    }

    const reader =
    new FileReader();

    reader.onload =
    async function(e){

        try{

            const backup =
            JSON.parse(
                e.target.result
            );

            const safe =
            await createSnapshot(
                "pre-restore",
                file.name
            );

            await applyBackup(
                backup,
                {
                    auditAction: "RESTORE",
                    auditDetails:
                    "Backup restored (" +
                    file.name + ")"
                }
            );

            document
            .getElementById(
                "restoreFileTop"
            )
            .value = "";

            if(safe){

                showUndoToast(
                    "Restore completed. Undo?",
                    safe.id
                );

            }

        }
        catch(ex){

            showToast(
                "Invalid Backup File\n\n" +
                (
                    ex && ex.message
                    ? ex.message
                    : String(ex)
                ),
                "error"

            );

        }

    };

    reader.readAsText(
        file
    );

}

/* --------------------
SNAPSHOTS / UNDO
-------------------- */

function escapeHtml(value){

    return String(
        value === undefined ||
        value === null
        ? ""
        : value
    )
    .replace(/&/g,"&amp;")
    .replace(/</g,"&lt;")
    .replace(/>/g,"&gt;")
    .replace(/"/g,"&quot;")
    .replace(/'/g,"&#39;");

}

function formatBytes(bytes){

    const value =
    bytes || 0;

    if(value < 1024){

        return value + " B";

    }

    if(value < 1048576){

        return (value/1024).toFixed(1) + " KB";

    }

    if(value < 1073741824){

        return (value/1048576).toFixed(1) + " MB";

    }

    return (value/1073741824).toFixed(1) + " GB";

}

async function applyBackup(backup, options){

    const opts =
    options || {};

    if(!backup || typeof backup !== "object" || Array.isArray(backup)){
        throw new Error("Invalid backup object.");
    }

    const hasMasterlist = Object.prototype.hasOwnProperty.call(backup, "suspensionMasterlist");
    let masterlist;
    if(hasMasterlist){
        if(!Array.isArray(backup.suspensionMasterlist)){
            throw new Error("Invalid suspension masterlist in backup.");
        }
        masterlist = backup.suspensionMasterlist.map(item=>{
            if(
                !item || typeof item.machine !== "string" || !item.machine.trim() ||
                typeof item.suspension !== "string" || !item.suspension.trim()
            ){
                throw new Error("Each masterlist entry needs a machine and suspension.");
            }
            return {
                machine: item.machine.trim().toUpperCase(),
                suspension: item.suspension.trim().toUpperCase()
            };
        });
    }

    const failures =
    [];

    const writeStore =
    async (label, saver, items) => {

        if(
            !Array.isArray(items)
        ){
            return;
        }

        try{
            await saver(items);
        }
        catch(err){

            failures.push(
                label + ": " +
                (
                    err && err.message
                    ? err.message
                    : String(err)
                )
            );

        }

    };

    await writeStore(
        "Allocation History",
        saveAllocationHistory,
        backup.allocationHistory
    );

    await writeStore(
        "Allocations",
        saveAllocations,
        backup.allocations
    );

    await writeStore(
        "Pullouts",
        savePullouts,
        backup.pullouts
    );

    await writeStore(
        "Audit Log",
        saveAuditLog,
        Array.isArray(backup.auditLog)
        ? backup.auditLog.slice().reverse()
        : undefined
    );

    await writeStore(
        "Suspension Masterlist",
        items=>dbReplaceAll(MASTERLIST_STORE, items),
        masterlist
    );

    if(
        Array.isArray(
            backup.machinesUP
        )
    ){

        localStorage.setItem(
            "machinesUP",
            JSON.stringify(
                backup.machinesUP
            )
        );

    }

    if(
        Array.isArray(
            backup.machinesDN
        )
    ){

        localStorage.setItem(
            "machinesDN",
            JSON.stringify(
                backup.machinesDN
            )
        );

    }

    if(
        backup.adminPassword
    ){

        localStorage.setItem(
            "adminPassword",
            backup.adminPassword
        );

    }

    localStorage.removeItem(
        "activeResetTimestamp"
    );

    localStorage.removeItem(
        "lastShiftKey"
    );

    loadDropdowns();

    loadAdminData();
    await loadMasterlist();

    await reconcileActiveAllocations();

    await refreshDashboard();

    await showActiveAllocations();

    await showAllocationHistory();

    await showPulloutHistory();

    await showPulloutSummary();

    await showSuspensionStatus();

    await showTopMachines();

    await showMachineHeatmap();

    await logAudit(
        opts.auditAction || "RESTORE",
        opts.auditDetails || "Backup restored"
    );

    await showAuditLog();

    const counts = {

        allocations:
        (await getAllocations()).length,

        allocationHistory:
        (await getAllocationHistory()).length,

        pullouts:
        (await getPullouts()).length,

        auditLog:
        await dbCount("auditLog"),

        masterlist:
        await dbCount(MASTERLIST_STORE)

    };

    const summary =

        "Restore Completed.\n\n" +

        "Active: " +
        counts.allocations +

        " | History: " +
        counts.allocationHistory +

        "\nPullouts: " +
        counts.pullouts +

        " | Audit: " +
        counts.auditLog +

        "\nMasterlist: " + counts.masterlist +
        (hasMasterlist ? "" : " (kept; this backup has no masterlist)") +

        (
            failures.length > 0
            ? "\n\nFailed:\n" +
              failures.join("\n")
            : ""
        );

    showToast(
        summary,
        failures.length > 0
        ? "error"
        : "info"
    );

    await loadSnapshots();

    return { failures, counts };

}

async function createSnapshot(
    reason,
    detail,
    options
){

    const opts =
    options || {};

    try{

        const data =
        await buildBackupObject();

        const counts = {

            allocations:
            data.allocations.length,

            allocationHistory:
            data.allocationHistory.length,

            pullouts:
            data.pullouts.length,

            auditLog:
            data.auditLog.length,

            masterlist:
            data.suspensionMasterlist.length

        };

        const total =
            counts.allocations +
            counts.allocationHistory +
            counts.pullouts;

        if(
            opts.skipIfEmpty !== false &&
            total === 0 &&
            counts.auditLog === 0 &&
            counts.masterlist === 0
        ){
            return null;
        }

        const record = {

            createdAt:
            new Date().toISOString(),

            reason:
            reason,

            detail:
            detail || "",

            shiftKey:
            getCurrentShiftKey(),

            counts:
            counts,

            bytes:
            JSON.stringify(data).length,

            data:
            data

        };

        let id;

        try{
            id = await dbAddOne(
                SNAPSHOT_STORE,
                record
            );
        }
        catch(err){

            if(
                err &&
                err.name === "QuotaExceededError"
            ){

                await pruneSnapshots({
                    keep: 2,
                    force: true
                });

                id = await dbAddOne(
                    SNAPSHOT_STORE,
                    record
                );

            }else{

                throw err;

            }

        }

        await pruneSnapshots({
            protectId: id
        });

        await logAudit(
            "SNAPSHOT",
            reason +
            (
                detail
                ? " | " + detail
                : ""
            )
        );

        return {
            id: id,
            createdAt: record.createdAt,
            reason: record.reason,
            detail: record.detail,
            counts: counts,
            bytes: record.bytes
        };

    }
    catch(err){

        console.error(
            "Snapshot failed:",
            err
        );

        return null;

    }

}

function listSnapshots(){

    return openDatabase().then(db=>
        new Promise((resolve,reject)=>{

            const metas = [];

            const transaction =
            db.transaction(
                SNAPSHOT_STORE,
                "readonly"
            );

            const request =
            transaction
            .objectStore(SNAPSHOT_STORE)
            .openCursor();

            request.onsuccess =
            function(){

                const cursor =
                request.result;

                if(!cursor){

                    resolve(metas);

                    return;

                }

                const value =
                cursor.value;

                metas.push({

                    id: value.id,
                    createdAt: value.createdAt,
                    reason: value.reason,
                    detail: value.detail,
                    shiftKey: value.shiftKey,
                    counts: value.counts,
                    bytes: value.bytes

                });

                cursor.continue();

            };

            request.onerror =
            () => reject(request.error);

        })
    );

}

function getSnapshot(id){

    return dbGetOne(
        SNAPSHOT_STORE,
        id
    );

}

function deleteSnapshotRaw(id){

    return dbDeleteOne(
        SNAPSHOT_STORE,
        id
    );

}

async function pruneSnapshots(options){

    const opts =
    options || {};

    const keep =
    opts.keep || 2;

    const metas =
    (await listSnapshots())
    .sort(
        (a,b)=>
        new Date(a.createdAt) -
        new Date(b.createdAt)
    );

    if(metas.length <= keep){
        return 0;
    }

    let maxBytes =
    SNAPSHOT_MAX_BYTES;

    try{

        const estimate =
        await getStorageEstimate();

        if(estimate.quota){

            maxBytes =
            Math.min(
                SNAPSHOT_MAX_BYTES,
                Math.floor(
                    estimate.quota * 0.10
                )
            );

        }

    }
    catch(err){}

    let count =
    metas.length;

    let total =
    metas.reduce(
        (sum,item)=>
        sum + (item.bytes || 0),
        0
    );

    let removed = 0;

    const newestId =
    metas[metas.length - 1].id;

    for(const meta of metas){

        const mustTrim =
            opts.force === true ||
            count > MAX_SNAPSHOTS ||
            total > maxBytes;

        if(!mustTrim){
            break;
        }

        if(count <= keep){
            break;
        }

        if(
            meta.id === newestId ||
            meta.id === opts.protectId
        ){
            continue;
        }

        await dbDeleteOne(
            SNAPSHOT_STORE,
            meta.id
        );

        count--;
        total -= (meta.bytes || 0);
        removed++;

    }

    return removed;

}

function showUndoToast(
    message,
    snapshotId,
    timeout
)

{

    if(
        snapshotId === undefined ||
        snapshotId === null
    ){
        return;
    }

    const toast =
    document.createElement("div");

    toast.className =
    "toast toastInfo";

    const text =
    document.createElement("span");

    text.innerText =
    message;

    const button =
    document.createElement("button");

    button.className =
    "toastAction";

    button.innerText =
    "Undo";

    button.onclick =
    function(){

        toast.remove();

        undoFromSnapshot(
            snapshotId
        );

    };

    toast.appendChild(text);

    toast.appendChild(button);

    document
    .getElementById("toastContainer")
    .appendChild(toast);

    setTimeout(
        () => toast.remove(),
        timeout || 20000
    );

}

async function undoFromSnapshot(snapshotId){

    const snapshot =
    await getSnapshot(snapshotId);

    if(!snapshot){

        showToast(
            "Snapshot no longer available.",
            "error"
        );

        return;

    }

    await createSnapshot(
        "pre-undo",
        "Undo snapshot #" + snapshotId
    );

    await applyBackup(
        snapshot.data,
        {
            auditAction: "UNDO",
            auditDetails:
            "Undo to snapshot #" +
            snapshotId
        }
    );

    showToast(
        "Undo complete.",
        "success"
    );

}

async function restoreSnapshot(snapshotId){

    const snapshot =
    await getSnapshot(snapshotId);

    if(!snapshot){

        showToast(
            "Snapshot no longer available.",
            "error"
        );

        return;

    }

    const password =
    prompt(
        "Enter Admin Password"
    );

    if(
        password !== getAdminPassword()
    ){

        showToast(
            "Unauthorized.",
            "error"
        );

        return;

    }

    const current =
        (await dbCount("allocations")) +
        " active, " +
        (await dbCount("allocationHistory")) +
        " history, " +
        (await dbCount("pullouts")) +
        " pullouts";

    const snapCounts =
    snapshot.counts ||
    {};

    const target =
        (snapCounts.allocations || 0) +
        " active, " +
        (snapCounts.allocationHistory || 0) +
        " history, " +
        (snapCounts.pullouts || 0) +
        " pullouts";

    const confirmed =
    confirm(
        "Restore this snapshot?\n\n" +
        "Snapshot: " +
        new Date(
            snapshot.createdAt
        ).toLocaleString() +
        " (" + snapshot.reason + ")\n" +
        "Snapshot has: " + target + "\n" +
        "Current data: " + current + "\n\n" +
        "Current data will be replaced."
    );

    if(!confirmed){

        showToast(
            "Cancelled.",
            "info"
        );

        return;

    }

    const safe =
    await createSnapshot(
        "pre-restore-snapshot",
        "Snapshot #" + snapshotId
    );

    await applyBackup(
        snapshot.data,
        {
            auditAction: "RESTORE",
            auditDetails:
            "Snapshot #" + snapshotId
        }
    );

    if(safe){

        showUndoToast(
            "Snapshot restored. Undo?",
            safe.id
        );

    }

}

async function downloadSnapshot(snapshotId){

    const snapshot =
    await getSnapshot(snapshotId);

    if(!snapshot){

        showToast(
            "Snapshot no longer available.",
            "error"
        );

        return;

    }

    const stamp =
    String(snapshot.createdAt)
    .replace(/[:.]/g,"-")
    .slice(0,19);

    downloadJSON(
        "Snapshot_" +
        stamp +
        "_" +
        snapshot.reason +
        ".json",
        snapshot.data
    );

}

async function deleteSnapshotPrompt(snapshotId){

    const password =
    prompt(
        "Enter Admin Password"
    );

    if(
        password !== getAdminPassword()
    ){

        showToast(
            "Unauthorized.",
            "error"
        );

        return;

    }

    const metas =
    await listSnapshots();

    if(metas.length <= 1){

        if(
            !confirm(
                "This is the only snapshot. Delete anyway?"
            )
        ){

            showToast(
                "Cancelled.",
                "info"
            );

            return;

        }

    }else if(
        !confirm(
            "Delete this snapshot?"
        )
    ){

        showToast(
            "Cancelled.",
            "info"
        );

        return;

    }

    await deleteSnapshotRaw(
        snapshotId
    );

    await logAudit(
        "SNAPSHOT",
        "Deleted snapshot #" +
        snapshotId
    );

    showToast(
        "Snapshot deleted.",
        "success"
    );

    await loadSnapshots();

    await checkStorageUsage();

}

async function createSnapshotManual(){

    const meta =
    await createSnapshot(
        "manual",
        "Manual snapshot",
        { skipIfEmpty: false }
    );

    if(meta){

        showToast(
            "Snapshot created.",
            "success"
        );

    }else{

        showToast(
            "Snapshot failed.",
            "error"
        );

    }

    await loadSnapshots();

    await checkStorageUsage();

}

async function updateSnapshotSummary(metas){

    const element =
    document.getElementById(
        "snapshotSummary"
    );

    if(!element){
        return;
    }

    const totalBytes =
    metas.reduce(
        (sum,item)=>
        sum + (item.bytes || 0),
        0
    );

    const estimate =
    await getStorageEstimate();

    const quota =
    estimate.quota || 0;

    element.innerText =

        metas.length +
        " snapshot(s), " +
        formatBytes(totalBytes) +

        (
            quota > 0
            ? " of " +
              formatBytes(quota) +
              " available"
            : ""
        );

}

async function loadSnapshots(){

    const tbody =
    document.querySelector(
        "#snapshotsTable tbody"
    );

    if(!tbody){
        return;
    }

    const metas =
    (await listSnapshots())
    .sort(
        (a,b)=>
        new Date(b.createdAt) -
        new Date(a.createdAt)
    );

    if(metas.length === 0){

        tbody.innerHTML =
        '<tr><td colspan="5">No snapshots yet.</td></tr>';

        await updateSnapshotSummary(metas);

        return;

    }

    tbody.innerHTML =
    metas.map(meta=>{

        const counts =
        meta.counts || {};

        const records = [
            counts.allocations || 0,
            counts.allocationHistory || 0,
            counts.pullouts || 0,
            counts.auditLog || 0
        ].join(" / ");

        return `
        <tr>
            <td>${escapeHtml(new Date(meta.createdAt).toLocaleString())}</td>
            <td>
                <strong>${escapeHtml(meta.reason)}</strong>
                <div class="subText">${escapeHtml(meta.detail)}</div>
            </td>
            <td>${records}</td>
            <td>${formatBytes(meta.bytes)}</td>
            <td>
                <button class="btn" onclick="downloadSnapshot(${Number(meta.id)})">Download</button>
                <button class="btn saveBtn" onclick="restoreSnapshot(${Number(meta.id)})">Restore</button>
                <button class="btn deleteBtn" onclick="deleteSnapshotPrompt(${Number(meta.id)})">Delete</button>
            </td>
        </tr>
        `;

    }).join("");

    await updateSnapshotSummary(metas);

}

async function requestPersistentStorage(){

    try{

        if(
            navigator.storage &&
            navigator.storage.persist
        ){

            const already =
            navigator.storage.persisted
            ? await navigator.storage.persisted()
            : false;

            const granted =
            already
            ? true
            : await navigator.storage.persist();

            localStorage.setItem(
                "storagePersisted",
                granted ? "1" : "0"
            );

        }

    }
    catch(err){}

}

async function maybeStartupSnapshot(){

    try{

        const metas =
        await listSnapshots();

        if(metas.length > 0){

            const newest =
            metas.reduce(
                (a,b)=>
                new Date(a.createdAt) >
                new Date(b.createdAt)
                ? a
                : b
            );

            const ageHours =
            (
                Date.now() -
                new Date(newest.createdAt)
                .getTime()
            ) / 3600000;

            if(
                ageHours <
                SNAPSHOT_STALE_HOURS
            ){
                return;
            }

        }

        await createSnapshot(
            "startup",
            "Startup snapshot"
        );

    }
    catch(err){}

}

window.onload = async function(){

    try{

        await openDatabase();

        const migrated =
        await migrateFromLocalStorage();

        if(migrated){

            showToast(
                "Data migrated to IndexedDB.",
                "success"
            );

        }

    }
    catch(error){

        showToast(
            "Database unavailable: " + error.message,
            "error"
        );

        return;

    }

    await reconcileActiveAllocations();

    shiftMaintenance();

    loadDropdowns();

    loadAdminData();

    await checkStorageUsage();

    await showStorageBreakdown();

    await refreshDashboard();

    await showActiveAllocations();

    await showAllocationHistory();

    await showPulloutHistory();

    await showPulloutSummary();

    await showSuspensionStatus();

    await showAuditLog();

    await showTopMachines();

    await showMachineHeatmap();

    await loadMachineList();

    await loadMasterlist();

    await requestPersistentStorage();

    await maybeStartupSnapshot();

    await loadSnapshots();

    const searchBox =
    document.getElementById(
        "searchSuspension"
    );

    if(searchBox){

        searchBox.addEventListener(

            "keypress",

            function(event){

                if(
                    event.key === "Enter"
                ){

                    searchSuspension();

                }

            }

        );

    }

};

function getShift(){

    const now =
    new Date();

    const totalMinutes =
        now.getHours()*60 +
        now.getMinutes();

    if(
        totalMinutes >= 450 &&
        totalMinutes < 1170
    ){
        return "DAY";
    }

    return "NIGHT";

}

async function refreshDashboard(){

    const allocations =
    await getAllocationHistory();

    const pullouts =
    await getPullouts();

    const activeAllocations =
    await getAllocations();

const currentShiftKey =

getShiftKey(
    new Date()
);

const today =
new Date().toDateString();

const dailyAllocations =
allocations.filter(
    item =>
    new Date(
        item.timestamp
    ).toDateString() === today
);

const dailyMachineCount =
new Set(
    dailyAllocations.map(
        x => x.machine
    )
).size;

const average =
dailyMachineCount === 0
? 0
: Math.round(
    dailyAllocations.length /
    dailyMachineCount
);

const dailyPullouts =
pullouts.filter(
    item =>
    new Date(
        item.timestamp
    ).toDateString() === today
);

const dailyPulloutMachineCount =
new Set(
    dailyPullouts.map(
        x => x.machine
    )
).size;

const avgPullout =
dailyPulloutMachineCount === 0
? 0
: Math.round(
    dailyPullouts.length /
    dailyPulloutMachineCount
);

document
.getElementById(
    "avgPerMachine"
)
.innerText =
average;

document
.getElementById(
    "avgPulloutPerMachine"
)
.innerText =
avgPullout;

const duplicates =

new Set();

let duplicateFound = false;

activeAllocations.forEach(item=>{

    if(
        duplicates.has(
            item.suspension.toUpperCase()
        )
    ){
        duplicateFound = true;
    }

    duplicates.add(
        item.suspension.toUpperCase()
    );

});

const health =

document.getElementById(
    "systemHealthIndicator"
);

health.innerText =

duplicateFound
? "CHECK"
: "OK";

health.style.color =

duplicateFound
? "#ef4444"
: "#22c55e";

const upCount =

activeAllocations.filter(
    x => x.direction === "UP"
).length;

const dnCount =

activeAllocations.filter(
    x => x.direction === "DN"
).length;

document
.getElementById(
    "channelSummary"
)
.innerText =

upCount + " / " + dnCount;

    document
    .getElementById(
        "activeSuspensions"
    )
    .innerText =
    activeAllocations.length;

document
.getElementById(
    "activeMachines"
)
.innerText =

new Set(

    activeAllocations.map(
        x => x.machine
    )

).size;

const shiftAllocations =

allocations.filter(
    item =>
    getShiftKey(
        item.timestamp
    ) === currentShiftKey
).length;

document
.getElementById(
    "shiftAllocations"
)
.innerText =
shiftAllocations;

const shiftPullouts =

pullouts.filter(
    item =>
    getShiftKey(
        item.timestamp
    ) === currentShiftKey
).length;

document
.getElementById(
    "shiftPullouts"
)
.innerText =
shiftPullouts;

}

async function showActiveAllocations(){

    const allocations =
    (await getAllocations())
    .sort(
        (a,b)=>
        new Date(
            b.timestamp
        ) -
        new Date(
            a.timestamp
        )
    );

    const body =
    document.querySelector(
        "#activeAllocationTable tbody"
    );

    if(!body){
        return;
    }

    let html = "";

    allocations.forEach(item=>{

        html += `
        <tr>
            <td>
                ${new Date(
                    item.timestamp
                ).toLocaleString()}
            </td>

            <td>
                ${item.machine}
            </td>

            <td>
                ${item.direction}
            </td>

            <td>
                ${item.suspension}
            </td>
        </tr>
        `;

    });

    body.innerHTML = html;

}
