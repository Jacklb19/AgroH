import PagePrediccion from "../components/PagePrediccion";

export const metadata = {
  title: "Predicción de rendimiento",
  description: "Consulta el rendimiento esperado de un cultivo en un municipio de Colombia, su rango y qué pasaría con El Niño o La Niña.",
};

export default function Page() {
  return <PagePrediccion />;
}
