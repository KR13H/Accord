// Entry point for the Workshop phone app (workshop.html). Separate from the old Accord web app.
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import "./workshop.css";
import WorkshopApp from "./components/Workshop/WorkshopApp";

createRoot(document.getElementById("root")).render(
  <StrictMode>
    <WorkshopApp />
  </StrictMode>
);
