// import { Queue } from "bullmq";
// import IORedis from "ioredis";
import { Sequelize } from "sequelize";

export const sequelize = new Sequelize({
    dialect: "postgres",
    database: "postgres",
    username: "postgres",
    password: "MyGSTCafe@9088",
    host: "localhost",
    port: 5432,
    logging: false,
});
const connection =async () =>{
    try{
    await sequelize.authenticate();
    console.log("DB Connected!")
    }
    catch(e){
        console.log("Failed connect to DB: ",e);
    }
}
//  new IORedis({
//     maxRetriesPerRequest: null,
// });

const addQueue = async ()=>{
    try{
        const query= `CREATE TABLE IF NOT EXISTS "EmailQueue" (
                        "Id" BIGSERIAL PRIMARY KEY,
                        "Payload" JSONB NOT NULL,
                        "Status" VARCHAR(20) DEFAULT 'PENDING',
                        "Attempts" INT DEFAULT 0,
                        "Priority" INT DEFAULT 5,
                        "Error" TEXT,
                        "CreatedAt" TIMESTAMP DEFAULT NOW(),
                        "ProcessedAt" TIMESTAMP
                    );`;
        await sequelize.query(query);
         console.log("Table Created!")
    }
    catch(e){
        console.log("Error added in queue: " ,e);
    }
}

const start = async () => {
    await connection();
    await addQueue();
};

start();
// export const msgQueue = new Queue("msgQueue", {
//     connection,
// });
// await msgQueue.add("send-email", { message: "LOW" }, {
//     priority: 10,
// });

// await msgQueue.add("send-email", { message: "HIGH" }, {
//     priority: 8,
// });