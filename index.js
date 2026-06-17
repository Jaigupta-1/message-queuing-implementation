import express from "express";
import multer from "multer";
import { sequelize } from "./producer.js";
const app = express();
const port = 8000;

const upload = multer({
    storage: multer.memoryStorage(),
});

app.use(express.json());
app.use(express.urlencoded({ extended: true }));

app.post("/", upload.any(), async (req, res) => {

    const data = JSON.parse(req.body.data);

    // await msgQueue.add(
    // "send-email",
    // {
    //     message: "first",
    // },
    // {
    //     priority: 4,
    // }
// );
    let body ={
            body: data,
            attachments: req.files,
            cookie: req.headers.cookie,
            companyid: req.headers["companyid"]
        }
    await sequelize.query(`INSERT INTO "public"."EmailQueue" ("Payload","Status","Priority") values (:payload::jsonb,:status,:priority)`,{
        replacements:{
            payload:JSON.stringify(body),
            status:"PENDING",
            priority:1
        }
    })
    console.log("TASK Inserted!")


    // await msgQueue.add("send-email", {
    //     body: data,
    //     attachments: req.files,
    //     cookie: req.headers.cookie,
    //     companyid: req.headers["companyid"]
    // },{
    //     priority:1
    // });
    res.send({
        msg: "Email Sent",
    });
});

app.listen(port, () => {
    console.log(`Server is listening at port ${port}`);
});